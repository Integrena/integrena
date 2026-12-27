/** Top header bar with utility namespace selector, live SimulationClock pill, Auth token sheet & theme toggle. */

import { Clock, KeyRound, Moon, Sun } from 'lucide-react';
import { useTheme } from 'next-themes';
import * as React from 'react';
import {
  Badge,
  Button,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
  SheetTrigger,
} from '@integrena/ui';
import { useTwinContext } from '@/application/twin-context';
import { useTwinOverview } from '@/application/use-twin-queries';

export function AppHeaderBar() {
  const { utilityId, setUtilityId, adminToken, setAdminToken } = useTwinContext();
  const { data: overview } = useTwinOverview();
  const { resolvedTheme, setTheme } = useTheme();
  const [tokenDraft, setTokenDraft] = React.useState(adminToken);
  const [authOpen, setAuthOpen] = React.useState(false);

  const namespaces = overview?.namespaces ?? ['default'];
  const clock = overview?.clock;

  return (
    <header className="flex flex-wrap items-center justify-between gap-3 border-b border-border bg-card px-6 py-3">
      <div className="flex flex-wrap items-center gap-3">
        <div className="flex items-center gap-2">
          <Label htmlFor="studio-namespace-select" className="text-xs text-muted-foreground">
            Utility
          </Label>
          <Select value={utilityId} onValueChange={setUtilityId}>
            <SelectTrigger id="studio-namespace-select" className="h-8 w-40 text-xs">
              <SelectValue placeholder="default" />
            </SelectTrigger>
            <SelectContent>
              {namespaces.map((ns) => (
                <SelectItem key={ns} value={ns}>
                  {ns}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        {clock ? (
          <div className="flex items-center gap-2 rounded-md border border-border bg-muted/50 px-2.5 py-1 text-xs">
            <Clock aria-hidden="true" className="h-3.5 w-3.5 text-muted-foreground" />
            <Badge variant={clock.mode === 'FROZEN' ? 'warning' : 'success'} className="text-[10px]">
              {clock.mode}
            </Badge>
            <span className="font-mono text-foreground">{clock.currentUtc}</span>
            <span className="text-muted-foreground">({clock.speedMultiplier}x)</span>
          </div>
        ) : null}
      </div>

      <div className="flex items-center gap-2">
        <Sheet
          open={authOpen}
          onOpenChange={(open) => {
            setAuthOpen(open);
            if (open) setTokenDraft(adminToken);
          }}
        >
          <SheetTrigger asChild>
            <Button type="button" variant="outline" size="sm">
              <KeyRound aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
              {adminToken ? 'Admin Token Set' : 'Admin Auth'}
            </Button>
          </SheetTrigger>
          <SheetContent>
            <SheetHeader>
              <SheetTitle>Control Plane Admin Token</SheetTitle>
              <SheetDescription>
                Optional Bearer token sent when GridTwin runs with GRIDTWIN_ADMIN_TOKEN enabled.
                Stored strictly in memory for this tab session.
              </SheetDescription>
            </SheetHeader>
            <form
              className="mt-6 space-y-4"
              onSubmit={(e) => {
                e.preventDefault();
                setAdminToken(tokenDraft.trim());
                setAuthOpen(false);
              }}
            >
              <div className="space-y-1.5">
                <Label htmlFor="gridtwin-admin-token-input">GRIDTWIN_ADMIN_TOKEN</Label>
                <Input
                  id="gridtwin-admin-token-input"
                  type="password"
                  value={tokenDraft}
                  onChange={(e) => setTokenDraft(e.target.value)}
                  placeholder="Leave blank for loopback dev"
                />
              </div>
              <div className="flex items-center gap-2">
                <Button type="submit" size="sm">
                  Save Token
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={() => {
                    setTokenDraft('');
                    setAdminToken('');
                    setAuthOpen(false);
                  }}
                >
                  Clear
                </Button>
              </div>
            </form>
          </SheetContent>
        </Sheet>

        <Button
          type="button"
          variant="ghost"
          size="icon"
          aria-label="Toggle color theme"
          onClick={() => setTheme(resolvedTheme === 'dark' ? 'light' : 'dark')}
        >
          {resolvedTheme === 'dark' ? (
            <Sun aria-hidden="true" className="h-4 w-4" />
          ) : (
            <Moon aria-hidden="true" className="h-4 w-4" />
          )}
        </Button>
      </div>
    </header>
  );
}
