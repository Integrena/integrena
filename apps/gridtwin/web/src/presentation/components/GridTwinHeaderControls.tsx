/** Header slot controls for GridTwin inside @integrena/ui AppShell (clock, namespace, auth, theme). */

import { Clock, KeyRound } from 'lucide-react';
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
  ThemeToggleButton,
} from '@integrena/ui';
import { useTwinContext } from '@/application/twin-context';
import { useTwinOverview } from '@/application/use-twin-queries';

export function GridTwinClockPill(): React.JSX.Element | null {
  const { data: overview } = useTwinOverview();
  const clock = overview?.clock;
  if (!clock) {
    return null;
  }
  return (
    <div className="hidden items-center gap-2 rounded-md border border-border bg-muted/60 px-2.5 py-1 text-xs sm:flex">
      <Clock aria-hidden="true" className="h-3.5 w-3.5 text-muted-foreground" />
      <Badge variant={clock.mode === 'FROZEN' ? 'warning' : 'success'} className="text-[10px]">
        {clock.mode}
      </Badge>
      <span className="font-mono text-foreground">{clock.currentUtc}</span>
      <span className="text-muted-foreground">({clock.speedMultiplier}x)</span>
    </div>
  );
}

export function GridTwinHeaderActions(): React.JSX.Element {
  const { utilityId, setUtilityId, adminToken, setAdminToken } = useTwinContext();
  const { data: overview } = useTwinOverview();
  const [tokenDraft, setTokenDraft] = React.useState(adminToken);
  const [authOpen, setAuthOpen] = React.useState(false);

  const namespaces = overview?.namespaces ?? ['default'];

  return (
    <>
      <Select value={utilityId} onValueChange={setUtilityId}>
        <SelectTrigger
          id="studio-namespace-select"
          aria-label="Utility namespace"
          className="h-8 w-36 font-mono text-xs"
        >
          <SelectValue placeholder="default" />
        </SelectTrigger>
        <SelectContent>
          {namespaces.map((ns) => (
            <SelectItem key={ns} value={ns} className="font-mono text-xs">
              {ns}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>

      <Sheet
        open={authOpen}
        onOpenChange={(open) => {
          setAuthOpen(open);
          if (open) setTokenDraft(adminToken);
        }}
      >
        <SheetTrigger asChild>
          <Button type="button" variant="outline" size="sm" className="h-8">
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

      <ThemeToggleButton />
    </>
  );
}
