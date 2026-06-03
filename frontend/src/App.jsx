/**
 * frontend/src/App.jsx
 *
 * Root application component. Defines the top navigation bar and the client-side
 * route tree. NavLink is used so active links receive the .active class for
 * the blue underline indicator defined in App.css.
 */
import React from 'react';
import { Routes, Route, NavLink } from 'react-router-dom';
import OrderForm from './components/OrderForm/OrderForm';
import OrderTracker from './components/OrderTracker/OrderTracker';
import AdminDashboard from './components/AdminDashboard/AdminDashboard';
import './App.css';

/**
 * Root App component. Renders the sticky top nav and the route-matched page.
 *
 * @returns {JSX.Element}
 */
function App() {
  return (
    <>
      <header className="top-nav">
        <div className="nav-inner">
          <NavLink to="/" className="nav-logo">
            <span className="logo-dot" />
            EDOP
          </NavLink>
          <nav className="nav-links">
            <NavLink
              to="/"
              end
              className={({ isActive }) => `nav-link${isActive ? ' active' : ''}`}
            >
              Place Order
            </NavLink>
            <NavLink
              to="/admin"
              className={({ isActive }) => `nav-link${isActive ? ' active' : ''}`}
            >
              Admin Dashboard
            </NavLink>
          </nav>
        </div>
      </header>

      <div className="page-content">
        <Routes>
          <Route path="/" element={<OrderForm />} />
          <Route path="/track/:orderId" element={<OrderTracker />} />
          <Route path="/admin" element={<AdminDashboard />} />
        </Routes>
      </div>
    </>
  );
}

export default App;
