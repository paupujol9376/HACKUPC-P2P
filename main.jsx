import React from 'react';
import ReactDOM from 'react-dom/client';
import App from './App.jsx'; // Importem el teu disseny de la web

// Agafem el <div id="root"> del teu index.html i hi posem la teva App
ReactDOM.createRoot(document.getElementById('root')).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);