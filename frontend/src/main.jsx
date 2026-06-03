/**
 * frontend/src/main.jsx
 *
 * Vite React entry point. Mounts the root App component inside a BrowserRouter
 * so all child components have access to React Router hooks and navigation.
 */
import React from 'react';
import ReactDOM from 'react-dom/client';
import { BrowserRouter } from 'react-router-dom';
import './index.css';
import App from './App';

ReactDOM.createRoot(document.getElementById('root')).render(
  <React.StrictMode>
    <BrowserRouter>
      <App />
    </BrowserRouter>
  </React.StrictMode>,
);
