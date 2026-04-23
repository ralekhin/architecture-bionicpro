import React, { useEffect, useState } from 'react';
import ReportPage from './components/ReportPage';
import { login, handleCallback, checkAuth } from './auth';

const App: React.FC = () => {
  const [isAuthenticated, setIsAuthenticated] = useState<boolean | null>(null);

  useEffect(() => {
    const urlParams = new URLSearchParams(window.location.search);
    const code = urlParams.get('code');

    if (code) {
      // Обрабатываем колбэк от Keycloak
      handleCallback()
        .then(() => {
          window.history.replaceState({}, document.title, '/');
          setIsAuthenticated(true);
        })
        .catch(err => {
          console.error('Callback error:', err);
          setIsAuthenticated(false);
        });
    } else {
      // Проверяем текущую сессию
      checkAuth()
        .then(setIsAuthenticated)
        .catch(() => setIsAuthenticated(false));
    }
  }, []);

  if (isAuthenticated === null) {
    return <div>Loading...</div>;
  }

  return (
    <div className="App">
      <ReportPage isAuthenticated={isAuthenticated} onLogin={login} />
    </div>
  );
};

export default App;