/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_COCKPIT_URL?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
