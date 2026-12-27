/** Tabbed Live Electrical Topology Inspector (Transformers, Feeders, Meters) with 1-click fault actions. */

import { toast } from 'sonner';
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { useTwinMutations } from '@/application/use-twin-queries';
import { healthBadgeVariant, type TopologySnapshot } from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';

export function TopologyInspectorCard({ topology }: { readonly topology: TopologySnapshot }) {
  const { tripTransformer, restoreTransformer, tripFeeder, restoreFeeder, updateMeterState } =
    useTwinMutations();

  return (
    <Card>
      <CardHeader>
        <CardTitle>Live Electrical Topology Inspector</CardTitle>
      </CardHeader>
      <CardContent>
        <Tabs defaultValue="transformers">
          <TabsList variant="underline">
            <TabsTrigger variant="underline" value="transformers">
              Transformers ({topology.transformers.length})
            </TabsTrigger>
            <TabsTrigger variant="underline" value="feeders">
              Feeders ({topology.feeders.length})
            </TabsTrigger>
            <TabsTrigger variant="underline" value="meters">
              Meters ({topology.meters.length})
            </TabsTrigger>
          </TabsList>

          <TabsContent value="transformers" className="pt-4">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Transformer</TableHead>
                  <TableHead>Feeder</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead>Loading</TableHead>
                  <TableHead>Oil Temp</TableHead>
                  <TableHead className="text-right">Action</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {topology.transformers.map((tx) => (
                  <TableRow key={tx.transformerId}>
                    <TableCell className="font-mono text-xs">{tx.transformerId}</TableCell>
                    <TableCell className="font-mono text-xs">{tx.feederId}</TableCell>
                    <TableCell>
                      <Badge variant={healthBadgeVariant(tx.status)}>{tx.status}</Badge>
                    </TableCell>
                    <TableCell className="tabular-nums">{tx.loadingPct.toFixed(1)}%</TableCell>
                    <TableCell className="tabular-nums">{tx.oilTempC.toFixed(1)} °C</TableCell>
                    <TableCell className="text-right">
                      {tx.status === 'TRIPPED' ? (
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          disabled={restoreTransformer.isPending}
                          onClick={() =>
                            restoreTransformer.mutate(tx.transformerId, {
                              onSuccess: () => toast.success(`Restored ${tx.transformerId}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            })
                          }
                        >
                          Restore
                        </Button>
                      ) : (
                        <Button
                          type="button"
                          size="sm"
                          variant="destructive"
                          disabled={tripTransformer.isPending}
                          onClick={() =>
                            tripTransformer.mutate(tx.transformerId, {
                              onSuccess: () => toast.warning(`Tripped ${tx.transformerId}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            })
                          }
                        >
                          Trip
                        </Button>
                      )}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </TabsContent>

          <TabsContent value="feeders" className="pt-4">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Feeder</TableHead>
                  <TableHead>Substation</TableHead>
                  <TableHead>Breaker</TableHead>
                  <TableHead>Weather Zone</TableHead>
                  <TableHead className="text-right">Action</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {topology.feeders.map((fdr) => (
                  <TableRow key={fdr.feederId}>
                    <TableCell className="font-mono text-xs">{fdr.feederId}</TableCell>
                    <TableCell className="font-mono text-xs">{fdr.substationId}</TableCell>
                    <TableCell>
                      <Badge variant={healthBadgeVariant(fdr.breakerState)}>
                        {fdr.breakerState}
                      </Badge>
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground">
                      {fdr.weatherZone}
                    </TableCell>
                    <TableCell className="text-right">
                      {fdr.breakerState === 'CLOSED' ? (
                        <Button
                          type="button"
                          size="sm"
                          variant="destructive"
                          disabled={tripFeeder.isPending}
                          onClick={() =>
                            tripFeeder.mutate(fdr.feederId, {
                              onSuccess: () => toast.warning(`Tripped ${fdr.feederId}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            })
                          }
                        >
                          Trip Feeder
                        </Button>
                      ) : (
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          disabled={restoreFeeder.isPending}
                          onClick={() =>
                            restoreFeeder.mutate(fdr.feederId, {
                              onSuccess: () => toast.success(`Restored ${fdr.feederId}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            })
                          }
                        >
                          Restore Feeder
                        </Button>
                      )}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </TabsContent>

          <TabsContent value="meters" className="pt-4">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Meter Serial</TableHead>
                  <TableHead>HES</TableHead>
                  <TableHead>Breaker</TableHead>
                  <TableHead>Comms</TableHead>
                  <TableHead>True / Reported kWh</TableHead>
                  <TableHead className="text-right">Quick Faults</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {topology.meters.slice(0, 20).map((m) => (
                  <TableRow key={m.meterSerial}>
                    <TableCell className="font-mono text-xs">{m.meterSerial}</TableCell>
                    <TableCell className="text-xs">{m.hesVendor}</TableCell>
                    <TableCell>
                      <Badge variant={healthBadgeVariant(m.breakerState)}>{m.breakerState}</Badge>
                    </TableCell>
                    <TableCell>
                      <Badge variant={healthBadgeVariant(m.commsState)}>{m.commsState}</Badge>
                    </TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">
                      {m.kwhTrue.toFixed(3)} / {m.kwhPrimaryReported.toFixed(3)}
                    </TableCell>
                    <TableCell className="space-x-2 text-right">
                      <Button
                        type="button"
                        size="sm"
                        variant="outline"
                        disabled={updateMeterState.isPending}
                        onClick={() =>
                          updateMeterState.mutate(
                            {
                              meterSerial: m.meterSerial,
                              commsState: m.commsState === 'ONLINE' ? 'SILENT_DROP' : 'ONLINE',
                            },
                            {
                              onSuccess: () => toast.info(`Updated comms for ${m.meterSerial}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            },
                          )
                        }
                      >
                        {m.commsState === 'ONLINE' ? 'Drop Comms' : 'Restore Comms'}
                      </Button>
                      <Button
                        type="button"
                        size="sm"
                        variant="outline"
                        disabled={updateMeterState.isPending}
                        onClick={() =>
                          updateMeterState.mutate(
                            {
                              meterSerial: m.meterSerial,
                              theftBypassRatio: m.theftBypassRatio > 0 ? 0.0 : 0.65,
                            },
                            {
                              onSuccess: () => toast.info(`Toggled theft on ${m.meterSerial}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            },
                          )
                        }
                      >
                        {m.theftBypassRatio > 0 ? 'Clear Theft' : 'Plant Theft'}
                      </Button>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </TabsContent>
        </Tabs>
      </CardContent>
    </Card>
  );
}
