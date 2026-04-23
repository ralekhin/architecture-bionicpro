import axios from 'axios';

const AUTH_URL = process.env.REACT_APP_AUTH_URL || 'http://localhost:8000';
const KEYCLOAK_URL = process.env.REACT_APP_KEYCLOAK_URL || 'http://localhost:8080';
const REALM = process.env.REACT_APP_KEYCLOAK_REALM || 'reports-realm';
const CLIENT_ID = process.env.REACT_APP_KEYCLOAK_CLIENT_ID || 'reports-frontend';
const REDIRECT_URI = window.location.origin + '/callback';

// Утилита для генерации PKCE параметров
function generateCodeVerifier(): string {
  const array = new Uint8Array(32);
  window.crypto.getRandomValues(array);
  return base64URLEncode(array);
}

function base64URLEncode(buffer: Uint8Array): string {
  return btoa(String.fromCharCode(...buffer))
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/, '');
}

async function generateCodeChallenge(verifier: string): Promise<string> {
  const encoder = new TextEncoder();
  const data = encoder.encode(verifier);
  const digest = await window.crypto.subtle.digest('SHA-256', data);
  return base64URLEncode(new Uint8Array(digest));
}

// Начало процесса логина (редирект на Keycloak)
export async function login(): Promise<void> {
  const verifier = generateCodeVerifier();
  sessionStorage.setItem('pkce_verifier', verifier);
  const challenge = await generateCodeChallenge(verifier);

  const authUrl = `${KEYCLOAK_URL}/realms/${REALM}/protocol/openid-connect/auth` +
    `?client_id=${CLIENT_ID}` +
    `&redirect_uri=${encodeURIComponent(REDIRECT_URI)}` +
    `&response_type=code` +
    `&scope=openid` +
    `&code_challenge=${challenge}` +
    `&code_challenge_method=S256`;

  window.location.href = authUrl;
}

// Обработка колбэка после входа (обмен кода на сессию)
export async function handleCallback(): Promise<void> {
  const params = new URLSearchParams(window.location.search);
  const code = params.get('code');
  if (!code) throw new Error('No code in callback');

  const verifier = sessionStorage.getItem('pkce_verifier');
  if (!verifier) throw new Error('No PKCE verifier found');

  await axios.post(
    `${AUTH_URL}/api/auth/token`,
    {
      code,
      redirect_uri: REDIRECT_URI,
      code_verifier: verifier
    },
    { withCredentials: true }
  );

  sessionStorage.removeItem('pkce_verifier');
}

// Проверка статуса аутентификации
export async function checkAuth(): Promise<boolean> {
  try {
    await axios.get(`${AUTH_URL}/api/protected`, { withCredentials: true });
    return true;
  } catch {
    return false;
  }
}

// Выход
export async function logout(): Promise<void> {
  await axios.post(`${AUTH_URL}/api/auth/logout`, {}, { withCredentials: true });
}

// Запрос отчёта
export async function downloadReport(): Promise<void> {
  const response = await axios.get(`${AUTH_URL}/api/reports`, {
    withCredentials: true
  });
  const { url } = response.data;
  window.open(url, '_blank');
}
