import { Moon, Sun } from 'lucide-react';
import * as React from 'react';
import { cn } from '../../lib/utils';
import { Button } from './button';

export type AppTheme = 'light' | 'dark';

const STORAGE_KEY = 'integrena-theme';

export interface AppThemeContextValue {
  readonly theme: AppTheme;
  readonly resolvedTheme: AppTheme;
  readonly setTheme: (next: AppTheme) => void;
  readonly toggleTheme: () => void;
}

const DEFAULT_THEME_VALUE: AppThemeContextValue = {
  theme: 'light',
  resolvedTheme: 'light',
  setTheme: () => undefined,
  toggleTheme: () => undefined,
};

const AppThemeContext = React.createContext<AppThemeContextValue>(DEFAULT_THEME_VALUE);

function readPersistedTheme(): AppTheme | null {
  if (typeof window === 'undefined') {
    return null;
  }
  try {
    const stored = window.localStorage.getItem(STORAGE_KEY);
    if (stored === 'dark' || stored === 'light') {
      return stored;
    }
  } catch {
    // Ignore storage access failures in restricted environments
  }
  return null;
}

function detectSystemTheme(): AppTheme {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
    return 'light';
  }
  return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
}

function persistTheme(theme: AppTheme): void {
  if (typeof window === 'undefined') {
    return;
  }
  try {
    window.localStorage.setItem(STORAGE_KEY, theme);
  } catch {
    // Ignore storage persistence errors
  }
}

function applyThemeToDocument(theme: AppTheme): void {
  if (typeof document === 'undefined') {
    return;
  }
  const root = document.documentElement;
  root.classList.toggle('dark', theme === 'dark');
  root.style.colorScheme = theme;
}

export function AppThemeProvider({
  defaultTheme,
  children,
}: {
  readonly defaultTheme?: AppTheme;
  readonly children: React.ReactNode;
}): React.JSX.Element {
  const [theme, setThemeState] = React.useState<AppTheme>(
    () => defaultTheme ?? readPersistedTheme() ?? detectSystemTheme(),
  );
  const pendingPersistRef = React.useRef(false);

  React.useEffect(() => {
    applyThemeToDocument(theme);
    if (pendingPersistRef.current) {
      pendingPersistRef.current = false;
      persistTheme(theme);
    }
  }, [theme]);

  const setTheme = React.useCallback((next: AppTheme) => {
    pendingPersistRef.current = true;
    setThemeState(next);
  }, []);

  const toggleTheme = React.useCallback(() => {
    pendingPersistRef.current = true;
    setThemeState((prev) => (prev === 'dark' ? 'light' : 'dark'));
  }, []);

  const value = React.useMemo<AppThemeContextValue>(
    () => ({
      theme,
      resolvedTheme: theme,
      setTheme,
      toggleTheme,
    }),
    [setTheme, theme, toggleTheme],
  );

  return <AppThemeContext.Provider value={value}>{children}</AppThemeContext.Provider>;
}

export function useAppTheme(): AppThemeContextValue {
  return React.useContext(AppThemeContext);
}

export function ThemeToggleButton({
  className,
}: {
  readonly className?: string;
}): React.JSX.Element {
  const { resolvedTheme, toggleTheme } = useAppTheme();
  return (
    <Button
      type="button"
      variant="ghost"
      size="icon"
      aria-label="Toggle color theme"
      title={resolvedTheme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
      onClick={toggleTheme}
      className={cn('h-8 w-8', className)}
    >
      {resolvedTheme === 'dark' ? (
        <Sun aria-hidden="true" className="h-4 w-4" />
      ) : (
        <Moon aria-hidden="true" className="h-4 w-4" />
      )}
    </Button>
  );
}
