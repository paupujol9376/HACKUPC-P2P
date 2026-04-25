from dataclasses import dataclass
from typing import List, Dict, Tuple

@dataclass
class NodeCapabilities:
    node_id: str
    vram_bytes: int
    tflops: float
    network_bandwidth_mbps: float

@dataclass
class LayerProfile:
    layer_idx: int
    memory_req_bytes: int
    flops_req: float
    is_attention: bool

@dataclass
class SubtaskPayload:
    subtask_id: str
    target_nodes: List[str]  # Multiple nodes if Tensor Parallelism is utilized
    layer_start: int
    layer_end: int
    requires_kv_cache: bool
    kv_cache_id_map: Dict[str, str] # Maps sequence/batch ID to KV state locator
    parallelism_strategy: str # "pipeline" or "tensor"
    tensor_parallel_degree: int

class WorkloadDistributor:
    def __init__(self, model_layers: List[LayerProfile], kv_cache_size_per_token: int):
        self.layers = model_layers
        self.kv_cache_size_per_token = kv_cache_size_per_token
        self.total_memory = sum(l.memory_req_bytes for l in self.layers)

    def _calculate_tensor_parallel_split(self, nodes: List[NodeCapabilities]) -> Tuple[List[str], int]:
        """
        Evaluates node capabilities to determine if Tensor Parallelism (intra-layer) is viable.
        Assumes Rust/C++ NCCL bindings are available for nodes with high network bandwidth.
        """
        # Minimum threshold for synchronous tensor operations (e.g., 10+ Gbps)
        tp_candidates = [n for n in nodes if n.network_bandwidth_mbps > 10000]
        
        if len(tp_candidates) >= 2:
            # Sort by compute capability to group the most powerful nodes
            tp_candidates.sort(key=lambda x: x.tflops, reverse=True)
            degree = min(len(tp_candidates), 8) # Arbitrary cap on TP degree
            selected = [n.node_id for n in tp_candidates[:degree]]
            return selected, degree
            
        return [], 1

    def distribute_workload(self, 
                            available_nodes: List[NodeCapabilities], 
                            batch_size: int, 
                            seq_len: int) -> List[SubtaskPayload]:
        """
        Calculates optimal split points and task payloads using hybrid PP/TP.
        """
        # Prioritize nodes with the largest VRAM for pipeline stages
        remaining_nodes = sorted(available_nodes, key=lambda n: n.vram_bytes, reverse=True)
        
        subtasks = []
        current_layer_idx = 0
        
        # Calculate dynamic memory required for KV cache based on input shape
        kv_memory_req = batch_size * seq_len * self.kv_cache_size_per_token

        while current_layer_idx < len(self.layers):
            if not remaining_nodes:
                raise RuntimeError("Insufficient cluster VRAM to distribute the complete model.")
            
            accumulated_memory = 0
            layer_start = current_layer_idx
            
            # Evaluate TP feasibility for the remaining nodes
            tp_nodes, tp_degree = self._calculate_tensor_parallel_split(remaining_nodes)
            
            if tp_degree > 1:
                assigned_nodes = tp_nodes
                # Remove assigned nodes from remaining
                used_nodes = [n for n in remaining_nodes if n.node_id in assigned_nodes]
                for n in used_nodes:
                    remaining_nodes.remove(n)
                
                # Combine VRAM across the TP group (simplified assumption of perfect load balancing)
                available_vram = sum(n.vram_bytes for n in used_nodes)
                strategy = "tensor"
            else:
                current_node = remaining_nodes.pop(0)
                available_vram = current_node.vram_bytes
                strategy = "pipeline"
                assigned_nodes = [current_node.node_id]

            # Accumulate sequential layers until the assigned node(s) VRAM is exhausted
            while current_layer_idx < len(self.layers):
                layer = self.layers[current_layer_idx]
                
                # Compute total memory footprint (weights + dynamic KV states)
                memory_needed = layer.memory_req_bytes
                if layer.is_attention:
                    memory_needed += kv_memory_req

                # Maintain a 10% VRAM safety margin for activation buffers
                if accumulated_memory + memory_needed > available_vram * 0.9: 
                    break
                
                accumulated_memory += memory_needed
                current_layer_idx += 1
            
            if current_layer_idx == layer_start:
                raise RuntimeError(f"Nodes {assigned_nodes} have insufficient VRAM for layer {layer_start}.")

            # Map the KV state locators to handle hand-offs in the sequential pipeline
            kv_map = {
                f"seq_{i}": f"p2p://{assigned_nodes[0]}/kv_cache/seq_{i}/layers_{layer_start}-{current_layer_idx-1}" 
                for i in range(batch_size)
            } if any(l.is_attention for l in self.layers[layer_start:current_layer_idx]) else {}

            subtasks.append(
                SubtaskPayload(
                    subtask_id=f"task_L{layer_start}_L{current_layer_idx-1}",
                    target_nodes=assigned_nodes,
                    layer_start=layer_start,
                    layer_end=current_layer_idx - 1,
                    requires_kv_cache=bool(kv_map),
                    kv_cache_id_map=kv_map,
                    parallelism_strategy=strategy,
                    tensor_parallel_degree=tp_degree
                )
            )

        return subtasks