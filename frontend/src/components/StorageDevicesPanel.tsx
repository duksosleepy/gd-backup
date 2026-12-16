import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Badge,
  Button,
  Card,
  Flex,
  ProgressBar,
  Tab,
  TabGroup,
  TabList,
  TabPanel,
  TabPanels,
  Text,
  TextInput,
  Title,
} from '@tremor/react'
import {
  CheckCircle2,
  Cloud,
  HardDrive,
  Network,
  Plus,
  RefreshCw,
  Trash2,
  AlertCircle,
} from 'lucide-react'
import React, { useState } from 'react'

import {
  attachJobDestination,
  deleteJobDestination,
  JOB_DESTINATIONS_QUERY_KEY,
  listJobDestinations,
  listStorageDevices,
  refreshStorageDevices,
  STORAGE_DEVICES_QUERY_KEY,
  testNetworkShare,
  testS3Destination,
} from '@/repository'
import {
  DetectedNetworkShare,
  DetectedSSDDevice,
  JobDestinationItem,
} from '@/types'
import Dialog from './Dialog'

function formatBytes(bytes: number): string {
  if (!bytes || bytes <= 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let idx = 0
  let val = bytes
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024
    idx += 1
  }
  return `${val >= 10 ? val.toFixed(1) : val.toFixed(2)} ${units[idx]}`
}

type AttachCandidate =
  | { kind: 'ssd'; device: DetectedSSDDevice }
  | { kind: 'network'; share: DetectedNetworkShare }

const StorageDevicesPanel: React.FC = () => {
  const queryClient = useQueryClient()
  const devicesQuery = useQuery(listStorageDevices())
  const jobDestsQuery = useQuery(listJobDestinations())

  const [attachTarget, setAttachTarget] = useState<AttachCandidate | null>(null)
  const [selectedJobId, setSelectedJobId] = useState<string>('')
  const [subfolder, setSubfolder] = useState<string>('Backups')
  const [whenUnavailable, setWhenUnavailable] = useState<'skip' | 'fail'>('skip')

  const [uncDialogOpen, setUncDialogOpen] = useState(false)
  const [uncPathInput, setUncPathInput] = useState('')
  const [uncUser, setUncUser] = useState('')
  const [uncPassword, setUncPassword] = useState('')
  const [uncTestResult, setUncTestResult] = useState<DetectedNetworkShare | null>(null)

  const [s3TestResults, setS3TestResults] = useState<
    Record<string, { ok: boolean; message?: string; error?: string }>
  >({})

  const refreshMutation = useMutation({
    mutationFn: refreshStorageDevices,
    onSuccess: (data) => {
      queryClient.setQueryData(STORAGE_DEVICES_QUERY_KEY, data)
    },
  })

  const attachMutation = useMutation({
    mutationFn: async () => {
      if (!attachTarget) throw new Error('No device selected')
      const targetJobId = selectedJobId || jobDestsQuery.data?.[0]?.id
      if (!targetJobId) throw new Error('No backup job available')

      let dest: JobDestinationItem
      if (attachTarget.kind === 'ssd') {
        const d = attachTarget.device
        dest = {
          type: 'ssd',
          name: `${d.volume_label || d.drive_letter} (${d.drive_letter})`,
          volume_serial: d.volume_serial || undefined,
          volume_label: d.volume_label || undefined,
          drive_letter: d.drive_letter,
          subfolder: subfolder.trim(),
          when_unavailable: whenUnavailable,
        }
      } else {
        const s = attachTarget.share
        dest = {
          type: 'network',
          name: `LAN (${s.unc_path})`,
          unc_path: s.unc_path,
          subfolder: subfolder.trim(),
          when_unavailable: whenUnavailable,
        }
      }

      return await attachJobDestination(targetJobId, dest)
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: JOB_DESTINATIONS_QUERY_KEY })
      queryClient.invalidateQueries({ queryKey: ['pipelines'] })
      setAttachTarget(null)
    },
  })

  const detachMutation = useMutation({
    mutationFn: async ({
      jobId,
      destinationId,
    }: {
      jobId: string
      destinationId: string
    }) => await deleteJobDestination(jobId, destinationId),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: JOB_DESTINATIONS_QUERY_KEY })
      queryClient.invalidateQueries({ queryKey: ['pipelines'] })
    },
  })

  const uncTestMutation = useMutation({
    mutationFn: testNetworkShare,
    onSuccess: (res) => {
      setUncTestResult(res)
      queryClient.invalidateQueries({ queryKey: STORAGE_DEVICES_QUERY_KEY })
    },
  })

  const s3TestMutation = useMutation({
    mutationFn: testS3Destination,
    onSuccess: (res, vars) => {
      const key = `${vars.job_id}:${vars.destination_id}`
      setS3TestResults((prev) => ({ ...prev, [key]: res }))
    },
  })

  const openAttachDialog = (candidate: AttachCandidate) => {
    setAttachTarget(candidate)
    if (!selectedJobId && jobDestsQuery.data && jobDestsQuery.data.length > 0) {
      setSelectedJobId(jobDestsQuery.data[0].id)
    }
    setWhenUnavailable(candidate.kind === 'ssd' ? 'skip' : 'fail')
  }

  const inventory = devicesQuery.data
  const ssdDrives = inventory?.ssd_drives ?? []
  const networkShares = inventory?.network_shares ?? []
  const s3Destinations = inventory?.s3_destinations ?? []
  const jobsList = jobDestsQuery.data ?? []

  return (
    <Card className="mt-6">
      <Flex className="flex-wrap gap-3 justify-between items-center">
        <div>
          <Title>Storage Devices & Destinations</Title>
          <Text className="text-tremor-content-subtle dark:text-dark-tremor-content-subtle">
            Auto-discovers plugged SSDs and Windows LAN folders via Windows API, alongside per-job S3 & Google Drive destinations.
          </Text>
        </div>

        <Flex className="w-auto gap-2">
          {inventory && (
            <Badge color={inventory.is_windows ? 'emerald' : 'slate'}>
              {inventory.is_windows ? 'Windows API Active' : `Platform: ${inventory.platform}`}
            </Badge>
          )}
          <Button
            size="xs"
            variant="secondary"
            color="indigo"
            icon={RefreshCw}
            loading={refreshMutation.isPending || devicesQuery.isFetching}
            onClick={() => refreshMutation.mutate()}
          >
            Rescan
          </Button>
        </Flex>
      </Flex>

      <TabGroup className="mt-4">
        <TabList variant="line">
          <Tab icon={HardDrive}>Plugged SSDs ({ssdDrives.length})</Tab>
          <Tab icon={Network}>Windows LAN ({networkShares.length})</Tab>
          <Tab icon={Cloud}>S3 Remote ({s3Destinations.length})</Tab>
          <Tab>Job Destinations ({jobsList.length})</Tab>
        </TabList>

        <TabPanels>
          {/* Tab 1: Plugged SSD Storage */}
          <TabPanel>
            {devicesQuery.isPending ? (
              <Text className="mt-4">Scanning local & plugged SSD drives...</Text>
            ) : ssdDrives.length === 0 ? (
              <Text className="mt-4 italic">
                No external or secondary SSD drives detected. Plug in a USB/NVMe SSD on Windows to recognize it automatically.
              </Text>
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-2 gap-4 mt-4">
                {ssdDrives.map((dev) => {
                  const usedBytes = Math.max(0, dev.total_bytes - dev.free_bytes)
                  const usedPct =
                    dev.total_bytes > 0
                      ? Math.round((usedBytes / dev.total_bytes) * 100)
                      : 0

                  return (
                    <div
                      key={dev.id}
                      className="rounded-tremor-default border border-tremor-border dark:border-dark-tremor-border p-4 space-y-2"
                    >
                      <Flex className="justify-between items-start gap-2">
                        <div>
                          <Text className="font-semibold">
                            {dev.drive_letter} — {dev.volume_label || 'Drive'}
                          </Text>
                          <Text className="text-xs text-tremor-content-subtle dark:text-dark-tremor-content-subtle">
                            Serial: {dev.volume_serial || 'N/A'} • FS: {dev.filesystem || 'Unknown'}
                          </Text>
                        </div>
                        <Flex className="w-auto gap-1.5">
                          <Badge color={dev.is_ssd ? 'emerald' : 'slate'} size="xs">
                            {dev.media_type}
                          </Badge>
                          <Badge color={dev.is_removable ? 'indigo' : 'slate'} size="xs">
                            {dev.bus_type}
                          </Badge>
                          {dev.is_system_drive && (
                            <Badge color="amber" size="xs">
                              OS
                            </Badge>
                          )}
                        </Flex>
                      </Flex>

                      <ProgressBar
                        value={usedPct}
                        color={usedPct > 90 ? 'rose' : 'indigo'}
                        className="mt-2"
                      />

                      <Flex className="justify-between items-center pt-1">
                        <Text className="text-xs">
                          {formatBytes(dev.free_bytes)} free / {formatBytes(dev.total_bytes)}
                        </Text>
                        <Button
                          size="xs"
                          variant="secondary"
                          color="indigo"
                          icon={Plus}
                          disabled={jobsList.length === 0}
                          onClick={() => openAttachDialog({ kind: 'ssd', device: dev })}
                        >
                          Attach to Job
                        </Button>
                      </Flex>
                    </div>
                  )
                })}
              </div>
            )}
          </TabPanel>

          {/* Tab 2: Windows Network (LAN) Storage */}
          <TabPanel>
            <Flex className="justify-between items-center mt-4 mb-3">
              <Text className="text-sm">
                Connected and remembered Windows SMB/UNC shares on your LAN.
              </Text>
              <Button
                size="xs"
                variant="secondary"
                color="indigo"
                icon={Plus}
                onClick={() => {
                  setUncTestResult(null)
                  setUncDialogOpen(true)
                }}
              >
                Add / Test UNC Folder
              </Button>
            </Flex>

            {networkShares.length === 0 ? (
              <Text className="italic">
                No Windows LAN shares detected yet. Click &quot;Add / Test UNC Folder&quot; to register a path like \\192.168.1.50\Backups.
              </Text>
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                {networkShares.map((share) => (
                  <div
                    key={share.id}
                    className="rounded-tremor-default border border-tremor-border dark:border-dark-tremor-border p-4 space-y-2"
                  >
                    <Flex className="justify-between items-start gap-2">
                      <div className="min-w-0">
                        <Text className="font-semibold truncate">{share.unc_path}</Text>
                        <Text className="text-xs text-tremor-content-subtle dark:text-dark-tremor-content-subtle">
                          {share.drive_letter ? `Mapped ${share.drive_letter} • ` : ''}
                          Source: {share.source_kind}
                        </Text>
                      </div>
                      <Badge color={share.online ? 'emerald' : 'rose'} size="xs">
                        {share.online ? 'Online' : 'Offline'}
                      </Badge>
                    </Flex>

                    {share.error && !share.online && (
                      <Text className="text-xs text-rose-500 truncate">{share.error}</Text>
                    )}

                    <Flex className="justify-end pt-1">
                      <Button
                        size="xs"
                        variant="secondary"
                        color="indigo"
                        icon={Plus}
                        disabled={jobsList.length === 0}
                        onClick={() => openAttachDialog({ kind: 'network', share })}
                      >
                        Attach to Job
                      </Button>
                    </Flex>
                  </div>
                ))}
              </div>
            )}
          </TabPanel>

          {/* Tab 3: S3 Remote Destinations */}
          <TabPanel>
            {s3Destinations.length === 0 ? (
              <Text className="mt-4 italic">
                No S3 destinations configured yet. Add a <code>type: &quot;s3&quot;</code> entry under a job&apos;s <code>destinations</code> key in <code>jobs.yml</code>.
              </Text>
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-2 gap-4 mt-4">
                {s3Destinations.map((s3) => {
                  const key = `${s3.job_id}:${s3.destination_id}`
                  const testRes = s3TestResults[key]
                  return (
                    <div
                      key={s3.id}
                      className="rounded-tremor-default border border-tremor-border dark:border-dark-tremor-border p-4 space-y-2"
                    >
                      <Flex className="justify-between items-start gap-2">
                        <div className="min-w-0">
                          <Text className="font-semibold truncate">
                            {s3.name} ({s3.job_name})
                          </Text>
                          <Text className="text-xs text-tremor-content-subtle dark:text-dark-tremor-content-subtle truncate">
                            s3://{s3.bucket}/{s3.prefix}
                            {s3.region ? ` • ${s3.region}` : ''}
                            {s3.endpoint_url ? ` • ${s3.endpoint_url}` : ''}
                          </Text>
                        </div>
                        <Badge color={s3.enabled ? 'indigo' : 'slate'} size="xs">
                          {s3.storage_class || 'STANDARD'}
                        </Badge>
                      </Flex>

                      <Flex className="justify-between items-center pt-1 gap-2">
                        <div className="text-xs">
                          {testRes && (
                            <span
                              className={`inline-flex items-center gap-1 ${
                                testRes.ok ? 'text-emerald-600' : 'text-rose-500'
                              }`}
                            >
                              {testRes.ok ? (
                                <CheckCircle2 className="w-3.5 h-3.5" />
                              ) : (
                                <AlertCircle className="w-3.5 h-3.5" />
                              )}
                              {testRes.ok ? testRes.message : testRes.error}
                            </span>
                          )}
                        </div>
                        <Button
                          size="xs"
                          variant="secondary"
                          color="indigo"
                          loading={s3TestMutation.isPending}
                          onClick={() =>
                            s3TestMutation.mutate({
                              job_id: s3.job_id,
                              destination_id: s3.destination_id,
                            })
                          }
                        >
                          Test S3
                        </Button>
                      </Flex>
                    </div>
                  )
                })}
              </div>
            )}
          </TabPanel>

          {/* Tab 4: Multi-Destination Summary per Job */}
          <TabPanel>
            <div className="space-y-3 mt-4">
              {jobsList.map((job) => (
                <div
                  key={job.id}
                  className="rounded-tremor-default border border-tremor-border dark:border-dark-tremor-border p-4"
                >
                  <Flex className="justify-between items-center mb-2">
                    <Text className="font-semibold">{job.name}</Text>
                    <Badge color={job.enabled ? 'emerald' : 'slate'} size="xs">
                      {job.destinations.length} destination(s)
                    </Badge>
                  </Flex>

                  <div className="space-y-1.5">
                    {job.destinations.map((dest, idx) => (
                      <Flex
                        key={dest.id || `${dest.type}-${idx}`}
                        className="justify-between items-center text-sm bg-slate-50 dark:bg-slate-900/50 rounded px-3 py-1.5"
                      >
                        <Flex className="w-auto gap-2 items-center min-w-0">
                          <Badge color="indigo" size="xs">
                            {dest.type.toUpperCase()}
                          </Badge>
                          <Text className="truncate font-medium">
                            {dest.name || dest.id}
                          </Text>
                          <Text className="text-xs text-tremor-content-subtle truncate">
                            {dest.type === 's3' && `s3://${dest.bucket}/${dest.prefix || ''}`}
                            {dest.type === 'ssd' &&
                              `${dest.drive_letter || dest.volume_serial || ''} ${dest.subfolder ? `\\ ${dest.subfolder}` : ''}`}
                            {dest.type === 'network' &&
                              `${dest.unc_path || ''} ${dest.subfolder ? `\\ ${dest.subfolder}` : ''}`}
                            {dest.type === 'gdrive' && (dest.parent_id ? `Folder: ${dest.parent_id}` : 'Drive Root')}
                          </Text>
                        </Flex>

                        {dest.id && dest.id !== 'gdrive_default' && (
                          <Button
                            size="xs"
                            variant="light"
                            color="rose"
                            icon={Trash2}
                            onClick={() =>
                              detachMutation.mutate({
                                jobId: job.id,
                                destinationId: dest.id!,
                              })
                            }
                          >
                            Remove
                          </Button>
                        )}
                      </Flex>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          </TabPanel>
        </TabPanels>
      </TabGroup>

      {/* Attach SSD / LAN to Job Dialog */}
      <Dialog
        isOpen={!!attachTarget}
        title={
          attachTarget?.kind === 'ssd'
            ? `Attach SSD (${attachTarget.device.drive_letter})`
            : `Attach Network Share (${attachTarget?.share.unc_path ?? ''})`
        }
        onClose={() => setAttachTarget(null)}
      >
        <form
          className="space-y-4 w-80"
          onSubmit={(e) => {
            e.preventDefault()
            attachMutation.mutate()
          }}
        >
          <div>
            <Text className="mb-1 font-medium">Target Job</Text>
            <select
              className="w-full rounded-tremor-default border border-tremor-border dark:border-dark-tremor-border bg-tremor-background dark:bg-dark-tremor-background px-3 py-1.5 text-sm"
              value={selectedJobId}
              onChange={(e) => setSelectedJobId(e.target.value)}
            >
              {jobsList.map((j) => (
                <option key={j.id} value={j.id}>
                  {j.name} ({j.id})
                </option>
              ))}
            </select>
          </div>

          <div>
            <Text className="mb-1 font-medium">Subfolder</Text>
            <TextInput
              value={subfolder}
              onValueChange={setSubfolder}
              placeholder="e.g. Backups/L60SANGTAM"
            />
          </div>

          <div>
            <Text className="mb-1 font-medium">When Device Unavailable</Text>
            <select
              className="w-full rounded-tremor-default border border-tremor-border dark:border-dark-tremor-border bg-tremor-background dark:bg-dark-tremor-background px-3 py-1.5 text-sm"
              value={whenUnavailable}
              onChange={(e) => setWhenUnavailable(e.target.value as 'skip' | 'fail')}
            >
              <option value="skip">Skip with warning (other destinations continue)</option>
              <option value="fail">Fail destination branch</option>
            </select>
          </div>

          {attachMutation.isError && (
            <Text color="rose" className="text-xs">
              {(attachMutation.error as Error).message}
            </Text>
          )}

          <Flex className="justify-end gap-3 pt-2">
            <Button
              type="button"
              variant="secondary"
              color="slate"
              onClick={() => setAttachTarget(null)}
            >
              Cancel
            </Button>
            <Button type="submit" color="indigo" loading={attachMutation.isPending}>
              Save to jobs.yml
            </Button>
          </Flex>
        </form>
      </Dialog>

      {/* Add / Test UNC Network Folder Dialog */}
      <Dialog
        isOpen={uncDialogOpen}
        title="Add / Test Windows Network (UNC) Folder"
        onClose={() => setUncDialogOpen(false)}
      >
        <form
          className="space-y-4 w-80"
          onSubmit={(e) => {
            e.preventDefault()
            uncTestMutation.mutate({
              unc_path: uncPathInput,
              username: uncUser.trim() || undefined,
              password: uncPassword || undefined,
            })
          }}
        >
          <div>
            <Text className="mb-1 font-medium">UNC Path</Text>
            <TextInput
              value={uncPathInput}
              onValueChange={setUncPathInput}
              placeholder="\\192.168.1.50\Backups"
              required
            />
          </div>

          <div>
            <Text className="mb-1 font-medium">Username (optional)</Text>
            <TextInput
              value={uncUser}
              onValueChange={setUncUser}
              placeholder="DOMAIN\user or NAS user"
            />
          </div>

          <div>
            <Text className="mb-1 font-medium">Password (optional)</Text>
            <TextInput
              type="password"
              value={uncPassword}
              onValueChange={setUncPassword}
              placeholder="Optional SMB password"
            />
          </div>

          {uncTestResult && (
            <Text
              className="text-xs"
              color={uncTestResult.online ? 'emerald' : 'rose'}
            >
              {uncTestResult.online
                ? `Connected to ${uncTestResult.unc_path}`
                : uncTestResult.error || 'Could not reach UNC path'}
            </Text>
          )}

          <Flex className="justify-end gap-3 pt-2">
            <Button
              type="button"
              variant="secondary"
              color="slate"
              onClick={() => setUncDialogOpen(false)}
            >
              Close
            </Button>
            <Button type="submit" color="indigo" loading={uncTestMutation.isPending}>
              Test & Register
            </Button>
          </Flex>
        </form>
      </Dialog>
    </Card>
  )
}

export default StorageDevicesPanel
