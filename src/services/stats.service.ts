import { Injectable } from '@angular/core'
import { ConfigService } from 'tabby-core'
import { CustomMetric } from '../config'
import { exec, execFile } from 'child_process'
import { deflateRawSync } from 'zlib'
import { Subject } from 'rxjs'
import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'

const WIN_PS_ARGS = ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-EncodedCommand'];

const LOG_FILE = path.join(os.tmpdir(), 'tabby-server-stats.log');
let logCounter = 0;
function logDebug(msg: string) {
    if (!StatsService.isDebugEnabled) {
        return;
    }
    const line = `[${new Date().toISOString()}] ${msg}\n`;
    try {
        logCounter++;
        if (logCounter % 100 === 0) {
            try {
                const stat = fs.statSync(LOG_FILE);
                if (stat.size > 2 * 1024 * 1024) {
                    fs.writeFileSync(LOG_FILE, `[${new Date().toISOString()}] [log rotated]\n`);
                }
            } catch {}
        }
        fs.appendFileSync(LOG_FILE, line);
    } catch {}
    console.log(`[ServerStats] ${msg}`);
}

interface MetricState {
    lastAttempt: number
    lastSuccess: number
    value: string
    isFetching: boolean
}

interface SessionCache {
    lastBaseFetch: number
    lastBaseSuccess: number
    baseStats: { cpu: number; mem: number; disk: number; netRx: number; netTx: number }
    metricStates: Map<string, MetricState>
    // Cached after the first successful probe: SSH targets can be POSIX (sh + coreutils)
    // or Windows (PowerShell). Never re-probe once known.
    platformKind?: 'posix' | 'windows'
}

@Injectable({ providedIn: 'root' })
export class StatsService {
    public static isDebugEnabled = false;
    private baseStatsCommand = `export LC_ALL=C; PATH=$PATH:/usr/bin:/bin:/usr/sbin:/sbin; OS=$(uname -s 2>/dev/null || echo "Linux"); if [ "$OS" = "Darwin" ]; then cpu=$(ps -A -o %cpu | awk '{s+=$1} END {print s}' 2>/dev/null || echo "0"); mem=$(ps -A -o %mem | awk '{s+=$1} END {print s}' 2>/dev/null || echo "0"); disk=$(df -h / 2>/dev/null | awk 'NR==2{print $5}' | sed 's/%//' || echo "0"); echo "TABBY-STATS-START $cpu 0 0 $mem $disk"; else stats=$( (grep 'cpu ' /proc/stat; awk 'NR>2 {r+=$2; t+=$10} END{print r, t}' /proc/net/dev; sleep 1; grep 'cpu ' /proc/stat; awk 'NR>2 {r+=$2; t+=$10} END{print r, t}' /proc/net/dev) 2>/dev/null | awk 'NR==1 {t1=$2+$3+$4+$5+$6+$7+$8; i1=$5} NR==2 {rx1=$1; tx1=$2} NR==3 {t2=$2+$3+$4+$5+$6+$7+$8; i2=$5} NR==4 {rx2=$1; tx2=$2} END { dt=t2-t1; di=i2-i1; cpu=(dt<=0)?0:(dt-di)/dt*100; rx=rx2-rx1; tx=tx2-tx1; printf "%.1f %.0f %.0f", cpu, rx, tx }' ); mem=$(free 2>/dev/null | awk 'NR==2{printf "%.2f", $3*100/$2 }'); disk=$(df -h / 2>/dev/null | awk 'NR==2{print $5}' | sed 's/%//'); if [ -z "$stats" ]; then stats="0 0 0"; fi; if [ -z "$mem" ]; then mem="0"; fi; if [ -z "$disk" ]; then disk="0"; fi; echo "TABBY-STATS-START $stats $mem $disk"; fi`
    private serverCaches = new Map<string, SessionCache>();
    private fetchGuards = new Map<string, boolean>();
    public statsUpdated$ = new Subject<{ serverKey: string; stats: any }>();

    constructor(private config: ConfigService) {
        this.updateDebugState();
        this.config.changed$.subscribe(() => this.updateDebugState());
        this.config.ready$.subscribe(() => this.updateDebugState());
    }

    private updateDebugState() {
        StatsService.isDebugEnabled = Boolean(this.config?.store?.plugin?.serverStats?.debugLogging);
    }

    public getServerKey(session: any): string {
        if (!session) return 'default';
        if (session.profile) {
            if (session.profile.id) return `profile:${session.profile.id}`;
            if (session.profile.options?.host) {
                return `host:${session.profile.options.user || ''}@${session.profile.options.host}:${session.profile.options.port || 22}`;
            }
            if (session.profile.name) return `name:${session.profile.name}`;
        }
        if (session.ssh?.ssh?.config?.host) {
            return `ssh:${session.ssh.ssh.config.user || ''}@${session.ssh.ssh.config.host}:${session.ssh.ssh.config.port || 22}`;
        }
        if (session.savedTitle) return `title:${session.savedTitle}`;
        return `session:${session.id || 'default'}`;
    }

    private getSessionCache(session: any): SessionCache {
        const key = this.getServerKey(session);
        let cache = this.serverCaches.get(key);
        if (!cache) {
            cache = {
                lastBaseFetch: 0,
                lastBaseSuccess: 0,
                baseStats: { cpu: 0, mem: 0, disk: 0, netRx: 0, netTx: 0 },
                metricStates: new Map<string, MetricState>()
            };
            this.serverCaches.set(key, cache);
        }
        return cache;
    }

    getCachedStats(session: any): any | null {
        if (!session) return null;
        const key = this.getServerKey(session);
        const cache = this.serverCaches.get(key);
        if (!cache || (cache.lastBaseFetch === 0 && cache.metricStates.size === 0)) return null;
        const conf = this.config?.store?.plugin?.serverStats || {};
        const customMetrics: CustomMetric[] = conf.customMetrics || [];
        return {
            ...cache.baseStats,
            custom: customMetrics.map(m => ({
                id: m.id,
                value: cache.metricStates.get(m.id)?.value ?? '-'
            }))
        };
    }

    /**
     * Platform of an already-probed session, for callers that need it synchronously
     * (rendering the custom metrics that belong to the current target).
     * Returns null while an SSH target is still unprobed.
     */
    public getPlatformKind(session: any): 'posix' | 'windows' | null {
        if (!session) return null;
        const cache = this.serverCaches.get(this.getServerKey(session));
        if (cache?.platformKind) return cache.platformKind;
        if (!this.getSshClient(session)) {
            return process.platform === 'win32' ? 'windows' : 'posix';
        }
        return null;
    }

    isPlatformSupport(session: any): boolean {
        if (!session || session.open === false) {
            return false;
        }
        // SSH targets are always supported: the remote OS is classified on first fetch
        // (POSIX shell vs. Windows PowerShell), see resolvePlatformKind().
        if (this.getSshClient(session)) {
            return true;
        }
        // Local shells: POSIX platforms run /bin/sh, Windows runs PowerShell.
        return process.platform === 'linux' || process.platform === 'darwin' || process.platform === 'win32';
    }

    private getSshClient(session: any): any {
        const sshClient = session && session.ssh && session.ssh.ssh ? session.ssh.ssh : null;
        return sshClient && typeof sshClient.openSessionChannel === 'function' ? sshClient : null;
    }

    /**
     * Classifies the session target once and caches the result.
     * Windows is detected by asking the remote shell to run a plain cmd.exe echo; this works
     * whether sshd's default shell is cmd.exe, PowerShell or Git-Bash/msys bash.
     */
    private async resolvePlatformKind(sshClient: any, isSSH: boolean, cache: SessionCache): Promise<'posix' | 'windows'> {
        if (!isSSH) {
            return process.platform === 'win32' ? 'windows' : 'posix';
        }
        if (cache.platformKind) {
            return cache.platformKind;
        }
        let kind: 'posix' | 'windows' = 'posix';
        try {
            const probe = await this.exec(sshClient, 'cmd /c echo TABBY-WIN-PROBE', 15000, undefined, true);
            if (probe.includes('TABBY-WIN-PROBE')) {
                kind = 'windows';
            }
        } catch (err: any) {
            logDebug(`[platform:probe:error] ${err?.message || err}`);
        }
        cache.platformKind = kind;
        logDebug(`[platform] resolved ${kind}`);
        return kind;
    }

    /**
     * Drive letter ("D:") of the terminal's current directory, so the Windows disk metric
     * follows the path the user is actually working in instead of always `%SystemDrive%`.
     * Local sessions report the pty cwd (PowerShell; cmd.exe only with shell integration),
     * SSH sessions only via OSC 7 — most Windows remotes never emit it, hence the fallback.
     */
    private async getDiskDriveHint(session: any): Promise<string> {
        try {
            if (!session || typeof session.getWorkingDirectory !== 'function') return '';
            if (typeof session.supportsWorkingDirectory === 'function' && !session.supportsWorkingDirectory()) {
                return '';
            }
            const cwdPromise = Promise.resolve(session.getWorkingDirectory());
            const cwd = await new Promise<string | null>(resolve => {
                let done = false;
                const timer = setTimeout(() => {
                    if (!done) { done = true; resolve(null); }
                }, 2000);
                cwdPromise.then(value => {
                    if (done) return;
                    done = true;
                    clearTimeout(timer);
                    resolve(typeof value === 'string' && value ? value : null);
                }, () => {
                    if (done) return;
                    done = true;
                    clearTimeout(timer);
                    resolve(null);
                });
            });
            if (!cwd) return '';
            const match = cwd.match(/^([A-Za-z]):(?:[\\/]|$)/);
            return match ? match[1].toUpperCase() + ':' : '';
        } catch (err: any) {
            logDebug(`[diskHint:error] ${err?.message || err}`);
            return '';
        }
    }

    async fetchStats(session: any): Promise<any | null> {
        if (!session || session.open === false) return null;

        const serverKey = this.getServerKey(session);
        const cache = this.getSessionCache(session);
        const now = Date.now();
        const conf = this.config?.store?.plugin?.serverStats || {};
        const defaultInterval = Math.max(1, conf.defaultInterval || 3);
        const defaultMetrics = conf.defaultMetrics || { cpu: true, ram: true, disk: true, net: true };
        const isAnyDefaultMetricEnabled = Boolean(defaultMetrics.cpu || defaultMetrics.ram || defaultMetrics.disk || defaultMetrics.net);
        const customMetrics: CustomMetric[] = conf.customMetrics || [];

        // If another request is currently running for this server, return current stats immediately
        if (this.fetchGuards.get(serverKey)) {
            return {
                ...cache.baseStats,
                custom: customMetrics.map(m => ({
                    id: m.id,
                    value: cache.metricStates.get(m.id)?.value ?? '-'
                }))
            };
        }

        const sshClient = this.getSshClient(session);
        const isSSH = Boolean(sshClient);
        const isLocalSupported = !isSSH && (
            process.platform === 'linux' || process.platform === 'darwin' || process.platform === 'win32'
        );

        if (!isSSH && !isLocalSupported) {
            return null;
        }

        const platformKind = await this.resolvePlatformKind(sshClient, isSSH, cache);

        // Check if base stats need updating (with bootstrap fast-retry of 4s if no success yet)
        // On Windows every sample spawns a PowerShell process with WMI queries (~2s), so a
        // poll faster than that only burns CPU without producing fresher numbers.
        const hasInitialBase = cache.lastBaseSuccess > 0;
        const baseInterval = (platformKind === 'windows' ? Math.max(defaultInterval, 5) : defaultInterval) * 1000;
        const isBaseDue = isAnyDefaultMetricEnabled && (
            !hasInitialBase
                ? (cache.lastBaseFetch === 0 || (now - cache.lastBaseFetch >= 4000))
                : (now - cache.lastBaseSuccess >= baseInterval)
        );

        // Check which custom metrics are due
        const activeCustomMetrics = customMetrics.filter(m => !m.platform || m.platform === platformKind);
        const dueCustomMetrics: CustomMetric[] = [];
        for (const m of activeCustomMetrics) {
            let state = cache.metricStates.get(m.id);
            if (!state) {
                state = { lastAttempt: 0, lastSuccess: 0, value: '-', isFetching: false };
                cache.metricStates.set(m.id, state);
            }
            if (state.isFetching) {
                continue;
            }

            const mInterval = (m.interval && m.interval > 0 ? m.interval : defaultInterval) * 1000;
            const hasInitialValue = state.lastSuccess > 0 && state.value !== '-' && !state.value.startsWith('Err:');

            if (!hasInitialValue) {
                // Bootstrap/Pending mode: Metric has no valid data on screen yet.
                // Fetch immediately on connect (lastAttempt === 0), or retry promptly every 5s
                // until the first successful data point is obtained.
                if (state.lastAttempt === 0 || (now - state.lastAttempt >= 5000)) {
                    dueCustomMetrics.push(m);
                }
            } else {
                // Normal mode: Metric has valid data. Respect configured interval based on last successful fetch.
                if (now - state.lastSuccess >= mInterval) {
                    dueCustomMetrics.push(m);
                }
            }
        }

        // If neither base nor any custom metric is due, return cached data without firing SSH command
        if (!isBaseDue && dueCustomMetrics.length === 0) {
            return {
                ...cache.baseStats,
                custom: customMetrics.map(m => ({
                    id: m.id,
                    value: cache.metricStates.get(m.id)?.value ?? '-'
                }))
            };
        }

        this.fetchGuards.set(serverKey, true);

        // Mark executing metrics
        if (isBaseDue) {
            cache.lastBaseFetch = now;
        }
        for (const m of dueCustomMetrics) {
            const s = cache.metricStates.get(m.id);
            if (s) {
                s.isFetching = true;
                s.lastAttempt = now;
            }
        }

        logDebug(`[fetchStats] Server: ${serverKey}, baseDue=${isBaseDue}, dueMetrics=[${dueCustomMetrics.map(m => m.label || m.id).join(', ')}]`);

        const emitCurrentStats = () => {
            this.statsUpdated$.next({
                serverKey,
                stats: {
                    ...cache.baseStats,
                    custom: customMetrics.map(m => ({
                        id: m.id,
                        value: cache.metricStates.get(m.id)?.value ?? '-'
                    }))
                }
            });
        };

        const onStreamingBuffer = (currentBuffer: string) => {
            let updated = false;

            if (isBaseDue) {
                const match = currentBuffer.match(/TABBY-STATS-START\s+([\d\.]+)\s+([\d\.]+)\s+([\d\.]+)\s+([\d\.]+)\s+([\d\.]+)/);
                if (match && match.length >= 6) {
                    const newBase = {
                        cpu: parseFloat(match[1]) || 0,
                        netRx: parseFloat(match[2]) || 0,
                        netTx: parseFloat(match[3]) || 0,
                        mem: parseFloat(match[4]) || 0,
                        disk: parseFloat(match[5]) || 0
                    };
                    cache.lastBaseSuccess = Date.now();
                    cache.lastBaseFetch = Date.now();
                    if (cache.baseStats.disk !== newBase.disk || cache.baseStats.cpu !== newBase.cpu || cache.baseStats.mem !== newBase.mem || cache.baseStats.netRx !== newBase.netRx || cache.baseStats.netTx !== newBase.netTx) {
                        cache.baseStats = newBase;
                        updated = true;
                    }
                }
            }

            // Parse custom metrics via atomic single-line protocol: TABBY-CUSTOM-RES:<safeId>:<val>
            const customLineRegex = /TABBY-CUSTOM-RES:(m_[a-zA-Z0-9_-]+):([^\r\n]*)(?:\r?\n|$)/g;
            let cMatch: RegExpExecArray | null;
            while ((cMatch = customLineRegex.exec(currentBuffer)) !== null) {
                const targetSafeId = cMatch[1];
                let parsedVal = cMatch[2].replace(/\x1B\[[0-9;]*[a-zA-Z]/g, '').trim();

                const m = dueCustomMetrics.find(metric => ('m_' + metric.id.replace(/[^a-zA-Z0-9_-]/g, '')) === targetSafeId);
                if (m) {
                    const state = cache.metricStates.get(m.id);
                    if (state) {
                        state.isFetching = false;
                        state.lastAttempt = Date.now();

                        if (parsedVal.startsWith('Err:')) {
                            logDebug(`[metric:error] Server: ${serverKey}, ${m.label || m.id}: ${parsedVal}`);
                            state.value = parsedVal;
                        } else {
                            state.lastSuccess = Date.now();
                            if (state.value !== parsedVal) {
                                logDebug(`[metric:update] Server: ${serverKey}, ${m.label || m.id} -> ${parsedVal}`);
                                state.value = parsedVal;
                                updated = true;
                            }
                        }
                    }
                }
            }

            if (updated) {
                emitCurrentStats();
            }
        };

        const formatMetricCmd = (m: CustomMetric) => {
            const safeId = 'm_' + m.id.replace(/[^a-zA-Z0-9_-]/g, '');
            const mTimeout = Math.max(1, m.timeout || 30);
            return (
                `(\n` +
                `_out=$(\n` +
                `if command -v timeout >/dev/null 2>&1; then\n` +
                `timeout --kill-after=2s ${mTimeout}s /bin/sh <<'EOF_TABBY_${safeId}'\n` +
                `${m.command}\n` +
                `EOF_TABBY_${safeId}\n` +
                `else\n` +
                `/bin/sh <<'EOF_TABBY_${safeId}'\n` +
                `${m.command}\n` +
                `EOF_TABBY_${safeId}\n` +
                `fi 2>&1\n` +
                `)\n` +
                `_code=$?\n` +
                `if [ $_code -eq 124 ]; then\n` +
                `_val="Err: Timeout"\n` +
                `elif [ $_code -eq 0 ]; then\n` +
                `_val=$(printf '%s\\n' "$_out" | awk 'NF{p=$0} END{print p}' | tr '\\r\\n' '  ' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')\n` +
                `[ -z "$_val" ] && _val="0"\n` +
                `else\n` +
                `_msg=$(printf '%s\\n' "$_out" | tr '\\r\\n' '  ' | cut -c 1-60 | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')\n` +
                `_val="Err: \${_msg:-error}"\n` +
                `fi\n` +
                `printf 'TABBY-CUSTOM-RES:%s:%s\\n' "${safeId}" "$_val"\n` +
                `) &`
            );
        };

        try {
            let output: string | null = null;
            let totalTimeoutSec = 30;
            for (const m of dueCustomMetrics) {
                totalTimeoutSec += Math.max(1, m.timeout || 30);
            }
            const execTimeoutMs = Math.max(60000, totalTimeoutSec * 1000);

            if (platformKind === 'windows') {
                const diskDrive = isBaseDue ? await this.getDiskDriveHint(session) : '';
                const payload = this.buildWindowsPayload(isBaseDue, dueCustomMetrics, diskDrive);
                if (isSSH) {
                    // Raw (no /bin/sh wrapper): the remote shell may be cmd.exe or PowerShell.
                    output = await this.exec(sshClient, `powershell.exe ${WIN_PS_ARGS.join(' ')} ${payload}`, execTimeoutMs, onStreamingBuffer, true);
                } else if (isLocalSupported) {
                    // execFile, not exec: cmd.exe caps its command line at 8191 chars.
                    output = await this.execLocalWindows(payload, execTimeoutMs);
                }
            } else {
                const finalCommand = this.buildPosixCommand(isBaseDue, dueCustomMetrics, formatMetricCmd);
                if (isSSH) {
                    output = await this.exec(sshClient, finalCommand, execTimeoutMs, onStreamingBuffer);
                } else if (isLocalSupported) {
                    output = await this.execLocal(finalCommand, execTimeoutMs);
                }
            }

            if (output) {
                onStreamingBuffer(output);
            }
            emitCurrentStats();

            logDebug(`[fetchStats:done] Server: ${serverKey}, summary: ` + 
                customMetrics.map(m => `${m.label || m.id}=${cache.metricStates.get(m.id)?.value ?? '-'}`).join(' | '));

            return {
                ...cache.baseStats,
                custom: customMetrics.map(m => ({
                    id: m.id,
                    value: cache.metricStates.get(m.id)?.value ?? '-'
                }))
            };

        } catch (e: any) {
            logDebug(`[fetchStats:error] Server: ${serverKey}, error: ${e?.message || e}`);
            for (const m of dueCustomMetrics) {
                const state = cache.metricStates.get(m.id);
                if (state) {
                    state.isFetching = false;
                    state.lastAttempt = now;
                    // Do not erase existing valid numbers on temporary SSH drop
                    if (!state.value || state.value === '-') {
                        state.value = e && e.message && e.message.includes('Timeout') ? 'Err: Timeout' : '-';
                    }
                }
            }
            return {
                ...cache.baseStats,
                custom: customMetrics.map(m => ({
                    id: m.id,
                    value: cache.metricStates.get(m.id)?.value ?? '-'
                }))
            };
        } finally {
            for (const m of dueCustomMetrics) {
                const s = cache.metricStates.get(m.id);
                if (s) s.isFetching = false;
            }
            this.fetchGuards.delete(serverKey);
        }
    }

    /** POSIX (Linux / macOS / msys) command: parallel subshells, requires /bin/sh. */
    private buildPosixCommand(isBaseDue: boolean, dueCustomMetrics: CustomMetric[], formatMetricCmd: (m: CustomMetric) => string): string {
        const parts: string[] = ['export LC_ALL=C PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:$PATH"'];

        // Run all custom metrics concurrently in parallel subshells so lightweight commands
        // are never delayed by slower commands, regardless of what commands the user defines.
        for (const m of dueCustomMetrics) {
            parts.push(formatMetricCmd(m));
        }

        // Base stats (which contains sleep 1 for CPU diff) also runs concurrently in background
        if (isBaseDue) {
            parts.push(`(\n${this.baseStatsCommand}\n) &`);
        }

        parts.push('wait');
        parts.push('echo " TABBY-STATS-END"');
        return parts.join('\n') + '\n';
    }

    /**
     * Builds the PowerShell collector and returns its `-EncodedCommand` payload: a
     * deflated script wrapped in a short base64 loader stub. Callers prepend their own
     * invocation (`powershell.exe <args>`), so local runs can bypass cmd.exe's 8191-char
     * command-line limit with execFile and SSH runs can send the line raw.
     */
    private buildWindowsPayload(isBaseDue: boolean, dueCustomMetrics: CustomMetric[], diskDrive: string = ''): string {
        const lines: string[] = [];
        lines.push('$ErrorActionPreference = "SilentlyContinue"');
        lines.push('$ProgressPreference = "SilentlyContinue"');
        lines.push('try { [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false) } catch {}');
        lines.push('function FmtVal([double]$v, [string]$f) { return $v.ToString($f, [System.Globalization.CultureInfo]::InvariantCulture) }');

        if (isBaseDue) {
            lines.push('$cpu = 0.0; $mem = 0.0; $disk = 0.0; $rx = 0.0; $tx = 0.0');
            lines.push('try {');
            lines.push('  $os = Get-CimInstance Win32_OperatingSystem');
            lines.push('  if ($os) { $totalKb = [double]$os.TotalVisibleMemorySize; if ($totalKb -gt 0) { $mem = 100 - ([double]$os.FreePhysicalMemory / $totalKb * 100) } }');
            lines.push('  $cpuSample = Get-CimInstance Win32_PerfFormattedData_PerfOS_Processor -Filter "Name=\'_Total\'"');
            lines.push('  if ($cpuSample) { $cpu = [double]$cpuSample.PercentProcessorTime } else { $p = Get-CimInstance Win32_Processor | Measure-Object -Property LoadPercentage -Average; if ($p -and $p.Average) { $cpu = [double]$p.Average } }');
            // Disk follows the terminal's current directory when the session reports it
            // (PowerShell local tabs, OSC 7 reporting SSH shells); otherwise the system drive.
            lines.push('  $diskDrive = \'' + diskDrive.replace(/[^A-Za-z0-9:]/g, '') + '\'');
            lines.push('  if ($diskDrive -eq "") { $diskDrive = $env:SystemDrive }');
            lines.push('  $diskInfo = Get-CimInstance Win32_LogicalDisk -Filter ("DeviceID=\'" + $diskDrive + "\'") | Select-Object -First 1');
            lines.push('  if (-not $diskInfo) { $diskInfo = Get-CimInstance Win32_LogicalDisk -Filter ("DeviceID=\'" + $env:SystemDrive + "\'") | Select-Object -First 1 }');
            lines.push('  if (-not $diskInfo) { $diskInfo = Get-CimInstance Win32_LogicalDisk -Filter "DriveType=3" | Select-Object -First 1 }');
            lines.push('  if ($diskInfo -and [double]$diskInfo.Size -gt 0) { $disk = 100 - ([double]$diskInfo.FreeSpace / [double]$diskInfo.Size * 100) }');
            lines.push('  $net = Get-CimInstance Win32_PerfFormattedData_Tcpip_NetworkInterface');
            lines.push('  if ($net) { $rx = [double](($net | Measure-Object -Property BytesReceivedPersec -Sum).Sum); $tx = [double](($net | Measure-Object -Property BytesSentPersec -Sum).Sum) }');
            lines.push('  if (($rx -le 0) -and ($tx -le 0)) {');
            lines.push('    $n1 = Get-NetAdapterStatistics');
            lines.push('    if ($n1) {');
            lines.push('      $rx1 = [double](($n1 | Measure-Object -Property ReceivedBytes -Sum).Sum)');
            lines.push('      $tx1 = [double](($n1 | Measure-Object -Property SentBytes -Sum).Sum)');
            lines.push('      Start-Sleep -Milliseconds 900');
            lines.push('      $n2 = Get-NetAdapterStatistics');
            lines.push('      if ($n2) { $rx = [Math]::Max(0, [double](($n2 | Measure-Object -Property ReceivedBytes -Sum).Sum) - $rx1) / 0.9; $tx = [Math]::Max(0, [double](($n2 | Measure-Object -Property SentBytes -Sum).Sum) - $tx1) / 0.9 }');
            lines.push('    }');
            lines.push('  }');
            lines.push('} catch {}');
            lines.push('Write-Output ("TABBY-STATS-START " + (FmtVal $cpu "0.0") + " " + (FmtVal $rx "0") + " " + (FmtVal $tx "0") + " " + (FmtVal $mem "0.0") + " " + (FmtVal $disk "0"))');
        }

        // Custom metrics run inline in the same PowerShell process. The command text is
        // shipped base64-encoded and parsed at runtime by Invoke-Expression: a single
        // syntax error (e.g. "||" on PowerShell 5.1, or "... 2>/dev/null") must not
        // invalidate the whole collector script.
        for (const m of dueCustomMetrics) {
            const safeId = 'm_' + m.id.replace(/[^a-zA-Z0-9_-]/g, '');
            const encodedCmd = Buffer.from(m.command, 'utf8').toString('base64');
            lines.push(`$mText = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('${encodedCmd}'))`);
            lines.push('$mOut = @(); $mErr = ""');
            lines.push('$mPrevEap = $ErrorActionPreference; $ErrorActionPreference = "Stop"');
            lines.push('try { $mOut = @(Invoke-Expression $mText) } catch { $mErr = [string]$_.Exception.Message } finally { $ErrorActionPreference = $mPrevEap }');
            lines.push('$mVal = ""');
            lines.push('$mLines = @($mOut | ForEach-Object { [string]$_ } | Where-Object { $_.Trim() -ne "" })');
            lines.push('if ($mLines.Count -gt 0) { $mVal = $mLines[$mLines.Count - 1] }');
            // POSIX-flavoured commands (the shipped presets are Linux commands) usually fail
            // under PowerShell. Retry through Git-Bash / msys bash when the machine has one.
            lines.push('if ($mVal -eq "") {');
            lines.push('  $mBash = ""');
            lines.push('  foreach ($mP in @("$env:ProgramFiles\\Git\\bin\\bash.exe", "$env:ProgramFiles\\Git\\usr\\bin\\bash.exe", "$env:LOCALAPPDATA\\Programs\\Git\\bin\\bash.exe", \'C:\\msys64\\usr\\bin\\bash.exe\')) { if (-not $mBash -and (Test-Path $mP)) { $mBash = $mP } }');
            lines.push('  if ($mBash) {');
            // The command text travels through a temp script file: passing it as a -c
            // argument loses the embedded quotes on PowerShell 5.1.
            lines.push('    $mTmp = [System.IO.Path]::GetTempFileName()');
            lines.push('    $mText = $mText.Replace([string][char]13, "")');
            lines.push('    try { [System.IO.File]::WriteAllText($mTmp, $mText, (New-Object System.Text.UTF8Encoding($false))) } catch {}');
            lines.push('    $mTmpQ = "\'" + $mTmp.Replace([char]92, [char]47) + "\'"');
            lines.push('    $mBO = @(); $mBC = 1');
            lines.push('    try { $mBO = @(& $mBash $mTmpQ 2>&1); $mBC = $LASTEXITCODE } catch { $mBC = 1 }');
            lines.push('    Remove-Item $mTmp -Force');
            lines.push('    $mBL = @($mBO | ForEach-Object { [string]$_ } | Where-Object { $_.Trim() -ne "" })');
            lines.push('    if ($mBL.Count -gt 0) {');
            lines.push('      if ($mBC -eq 0) { $mVal = $mBL[$mBL.Count - 1]; $mErr = "" } elseif ($mErr -eq "") { $mErr = $mBL[$mBL.Count - 1] }');
            lines.push('    }');
            lines.push('  }');
            lines.push('}');
            lines.push('if ($mVal -eq "" -and $mErr -ne "") { $mVal = "Err: " + $mErr }');
            lines.push('$mVal = ($mVal -replace [string][char]13, " " -replace [string][char]10, " ")');
            lines.push('$mVal = $mVal.Trim()');
            lines.push('if ($mVal -eq "") { $mVal = "0" }');
            lines.push('if ($mVal.StartsWith("Err: ") -and $mVal.Length -gt 67) { $mVal = $mVal.Substring(0, 64) + "..." }');
            lines.push(`Write-Output ("TABBY-CUSTOM-RES:${safeId}:" + $mVal)`);
        }

        lines.push('Write-Output "TABBY-STATS-END"');

        const script = lines.join('\r\n');
        // The script is deflated and shipped inside a tiny loader stub: cmd.exe caps a
        // command line at 8191 chars, and the raw script can exceed that with many metrics.
        const payload = deflateRawSync(Buffer.from(script, 'utf8')).toString('base64');
        const stub = [
            '$b = [Convert]::FromBase64String("' + payload + '")',
            '$m = New-Object System.IO.MemoryStream(,$b)',
            '$d = New-Object System.IO.Compression.DeflateStream($m, [System.IO.Compression.CompressionMode]::Decompress)',
            '$r = New-Object System.IO.StreamReader($d, [System.Text.Encoding]::UTF8)',
            'Invoke-Expression $r.ReadToEnd()'
        ].join('\r\n');
        const encodedStub = Buffer.from(stub, 'utf16le').toString('base64');
        return encodedStub;
    }

    private execLocalWindows(payload: string, timeoutMs: number = 45000): Promise<string> {
        return new Promise((resolve) => {
            execFile('powershell.exe', [...WIN_PS_ARGS, payload], {
                timeout: timeoutMs,
                windowsHide: true,
                maxBuffer: 8 * 1024 * 1024
            }, (error, stdout) => {
                if (error) {
                    logDebug(`[execLocalWindows:error] ${error.message}`);
                    resolve('');
                } else {
                    resolve(stdout);
                }
            });
        });
    }

    private execLocal(cmd: string, timeoutMs: number = 45000): Promise<string> {
        return new Promise((resolve) => {
            exec(cmd, { timeout: timeoutMs, windowsHide: true }, (error, stdout) => {
                if (error) {
                    logDebug(`[execLocal:error] ${error.message}`);
                    resolve('');
                } else {
                    resolve(stdout);
                }
            });
        });
    }

    private async exec(sshClient: any, cmd: string, timeoutMs: number = 45000, onChunk?: (buffer: string) => void, raw: boolean = false): Promise<string> {
        const startTime = Date.now();
        logDebug(`[exec:start] timeout=${timeoutMs}ms, cmdLength=${cmd.length}, raw=${raw}`);
        const shellCommand = raw
            ? cmd
            : `/bin/sh -c 'eval "$(printf %b "${Array.from(Buffer.from(cmd), byte => String.raw`\\0${byte.toString(8).padStart(3, '0')}`).join('')}")"'`;

        let timeoutTimer: any = null;
        const timeout = new Promise<never>((_, reject) => {
            timeoutTimer = setTimeout(() => {
                logDebug(`[exec:timeout] Reached ${timeoutMs}ms limit`);
                reject(new Error('Stats: Timeout'));
            }, timeoutMs);
        });

        const run = async () => {
            let channel: any = null;
            try {
                const newChannel = await sshClient.openSessionChannel();
                channel = await sshClient.activateChannel(newChannel);
                logDebug(`[exec:channel] Activated channel`);
            } catch (err: any) {
                logDebug(`[exec:channel:error] ${err?.message || err}`);
                throw err;
            }

            return new Promise<string>((resolve, reject) => {
                let buffer = '';
                let stderrBuffer = '';
                let resolved = false;
                const subs: any[] = [];
                const decoder = new TextDecoder('utf-8');

                const cleanup = () => {
                    subs.forEach(s => {
                        try { s.unsubscribe(); } catch(e){}
                    });
                    if (channel) {
                        try { channel.close(); } catch(e){}
                    }
                };

                const finish = (reason: string) => {
                    if (resolved) return;
                    resolved = true;
                    const elapsed = Date.now() - startTime;
                    logDebug(`[exec:finish] Reason=${reason}, duration=${elapsed}ms, stdoutLen=${buffer.length}, stderrLen=${stderrBuffer.length}`);
                    cleanup();
                    resolve(buffer);
                };

                const processData = (chunk: any) => {
                    let text = '';
                    if (typeof chunk === 'string') {
                        text = chunk;
                    } else if (Buffer.isBuffer(chunk)) {
                        text = chunk.toString('utf8');
                    } else if (chunk instanceof ArrayBuffer || ArrayBuffer.isView(chunk)) {
                        text = decoder.decode(chunk, { stream: true });
                    } else {
                        text = String(chunk);
                    }

                    buffer += text;

                    if (onChunk) {
                        try {
                            onChunk(buffer);
                        } catch (err) {
                            logDebug(`[exec:onChunk:error] ${err}`);
                        }
                    }

                    if (!resolved && buffer.includes('TABBY-STATS-END')) {
                        finish('end_tag');
                    }
                };

                // STDOUT
                if (channel.data$) {
                    subs.push(channel.data$.subscribe({
                        next: (data: any) => processData(data),
                        error: (err: any) => {
                            logDebug(`[exec:data$:error] ${err}`);
                            if (!resolved) {
                                cleanup();
                                reject(err);
                            }
                        },
                        complete: () => {
                            logDebug(`[exec:data$:complete]`);
                            setTimeout(() => finish('data_complete'), 100);
                        }
                    }));
                } else {
                    cleanup();
                    reject(new Error('Channel has no data$ observable'));
                    return;
                }

                // STDERR
                if (channel.extendedData$) {
                    subs.push(channel.extendedData$.subscribe({
                        next: (data: any) => {
                            let text = '';
                            if (typeof data === 'string') text = data;
                            else if (Buffer.isBuffer(data)) text = data.toString('utf8');
                            else if (data instanceof ArrayBuffer || ArrayBuffer.isView(data)) text = decoder.decode(data, { stream: true });
                            else text = String(data);
                            stderrBuffer += text;
                            logDebug(`[exec:stderr] ${text.trim()}`);
                        },
                        error: (err: any) => logDebug(`[exec:extendedData$:error] ${err}`)
                    }));
                }

                // EOF / CLOSED events
                if (channel.eof$) {
                    subs.push(channel.eof$.subscribe(() => {
                        logDebug(`[exec:eof$] Remote sent EOF (awaiting buffer processing/channel close)`);
                    }));
                }
                if (channel.closed$) {
                    subs.push(channel.closed$.subscribe(() => {
                        logDebug(`[exec:closed$] Remote channel closed`);
                        setTimeout(() => finish('closed'), 100);
                    }));
                }

                if (typeof channel.requestExec === 'function') {
                    channel.requestExec(shellCommand).catch((err: any) => {
                        logDebug(`[exec:requestExec:error] ${err?.message || err}`);
                        cleanup();
                        reject(err);
                    });
                } else if (typeof channel.exec === 'function') {
                    channel.exec(shellCommand).catch((err: any) => {
                        logDebug(`[exec:exec:error] ${err?.message || err}`);
                        cleanup();
                        reject(err);
                    });
                } else {
                    cleanup();
                    reject(new Error('Channel has no requestExec or exec method'));
                }
            });
        };

        try {
            return await Promise.race([run(), timeout]);
        } finally {
            if (timeoutTimer) {
                clearTimeout(timeoutTimer);
            }
        }
    }
}
