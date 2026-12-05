import React, { useCallback, useEffect, useRef, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Clock,
  CopyCheck,
  Database,
  Flame,
  Loader2,
  Play,
  Search,
  Sparkles,
  Upload,
} from 'lucide-react'
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Legend,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'

const API_BASE = '/api'

const DONUT_COLORS = ['#10b981', '#f59e0b', '#6366f1', '#ef4444']

const REASON_BADGE_STYLES = {
  SCHEMA_: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
  ANOMALY_OUT_OF_BOUNDS_GPS: 'bg-rose-500/15 text-rose-300 border-rose-500/30',
  ANOMALY_EXTREME_DELAY: 'bg-purple-500/15 text-purple-300 border-purple-500/30',
  ANOMALY_NEGATIVE_FARE: 'bg-red-500/15 text-red-300 border-red-500/30',
  ANOMALY_NEGATIVE_PASSENGERS: 'bg-orange-500/15 text-orange-300 border-orange-500/30',
}

function getReasonBadgeClass(reason = '') {
  for (const [prefix, cls] of Object.entries(REASON_BADGE_STYLES)) {
    if (reason.startsWith(prefix)) return cls
  }
  return 'bg-rose-500/15 text-rose-300 border-rose-500/30'
}

export default function App() {
  const [rowsInput, setRowsInput] = useState(50000)
  const [noiseInput, setNoiseInput] = useState(15)
  const [generating, setGenerating] = useState(false)
  const [uploading, setUploading] = useState(false)
  const [activeFileName, setActiveFileName] = useState(null)
  const [bannerMsg, setBannerMsg] = useState(null)

  const [pipelineStatus, setPipelineStatus] = useState({
    status: 'idle',
    elapsed_seconds: 0,
    last_error: null,
  })

  const [metrics, setMetrics] = useState(null)
  const [routesData, setRoutesData] = useState([])
  const [peakHoursData, setPeakHoursData] = useState([])
  const [routeMetric, setRouteMetric] = useState('total_ridership')

  const [recordTab, setRecordTab] = useState('cleaned')
  const [searchQuery, setSearchQuery] = useState('')
  const [page, setPage] = useState(1)
  const [recordsPayload, setRecordsPayload] = useState({
    records: [],
    total: 0,
    total_pages: 1,
  })

  const fileInputRef = useRef(null)
  const pollTimerRef = useRef(null)

  const fetchDashboardData = useCallback(async () => {
    try {
      const [mRes, rRes, pRes] = await Promise.all([
        fetch(`${API_BASE}/metrics`),
        fetch(`${API_BASE}/analytics/routes`),
        fetch(`${API_BASE}/analytics/peak-hours`),
      ])
      if (mRes.ok) {
        setMetrics(await mRes.json())
      }
      if (rRes.ok) {
        setRoutesData(await rRes.json())
      }
      if (pRes.ok) {
        setPeakHoursData(await pRes.json())
      }
    } catch (err) {
      console.error('Failed to fetch dashboard analytics:', err)
    }
  }, [])

  const fetchRecords = useCallback(async () => {
    try {
      const params = new URLSearchParams({
        type: recordTab,
        page: String(page),
        limit: '15',
        search: searchQuery,
      })
      const res = await fetch(`${API_BASE}/records?${params.toString()}`)
      if (res.ok) {
        setRecordsPayload(await res.json())
      }
    } catch (err) {
      console.error('Failed to fetch records:', err)
    }
  }, [recordTab, page, searchQuery])

  useEffect(() => {
    fetchDashboardData()
  }, [fetchDashboardData])

  useEffect(() => {
    if (metrics) {
      fetchRecords()
    }
  }, [metrics, fetchRecords])

  const stopPolling = () => {
    if (pollTimerRef.current) {
      clearInterval(pollTimerRef.current)
      pollTimerRef.current = null
    }
  }

  const startPollingStatus = useCallback(() => {
    stopPolling()
    pollTimerRef.current = setInterval(async () => {
      try {
        const res = await fetch(`${API_BASE}/pipeline/status`)
        if (!res.ok) return
        const data = await res.json()
        setPipelineStatus(data)
        if (data.status === 'completed') {
          stopPolling()
          setBannerMsg({
            type: 'success',
            text: `Spark RDD pipeline completed in ${data.elapsed_seconds}s.`,
          })
          await fetchDashboardData()
        } else if (data.status === 'failed') {
          stopPolling()
          setBannerMsg({
            type: 'error',
            text: `Pipeline failed: ${data.last_error || 'Unknown error'}`,
          })
        }
      } catch (err) {
        console.error('Polling error:', err)
      }
    }, 1000)
  }, [fetchDashboardData])

  useEffect(() => {
    return () => stopPolling()
  }, [])

  const handleGenerateData = async () => {
    setGenerating(true)
    setBannerMsg(null)
    try {
      const res = await fetch(`${API_BASE}/generate-data`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          rows: Number(rowsInput) || 50000,
          noise: Math.min(0.9, Math.max(0, Number(noiseInput) / 100)),
        }),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail || 'Generation failed')
      setActiveFileName(data.file_path)
      setBannerMsg({
        type: 'info',
        text: `Generated ${data.rows.toLocaleString()} synthetic rows (${data.size_mb} MB) at ${data.file_name}.`,
      })
    } catch (err) {
      setBannerMsg({ type: 'error', text: err.message })
    } finally {
      setGenerating(false)
    }
  }

  const handleUploadCsv = async (e) => {
    const file = e.target.files?.[0]
    if (!file) return
    setUploading(true)
    setBannerMsg(null)
    try {
      const formData = new FormData()
      formData.append('file', file)
      const res = await fetch(`${API_BASE}/upload`, {
        method: 'POST',
        body: formData,
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail || 'Upload failed')
      setActiveFileName(data.file_path)
      setBannerMsg({
        type: 'info',
        text: `Uploaded ${data.file_name} (${data.size_mb} MB) to data/raw/.`,
      })
    } catch (err) {
      setBannerMsg({ type: 'error', text: err.message })
    } finally {
      setUploading(false)
      e.target.value = ''
    }
  }

  const handleRunPipeline = async () => {
    setBannerMsg(null)
    try {
      const res = await fetch(`${API_BASE}/pipeline/run`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ input_file: activeFileName }),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail || 'Failed to start pipeline')
      setPipelineStatus({ status: 'running', elapsed_seconds: 0, last_error: null })
      startPollingStatus()
    } catch (err) {
      setBannerMsg({ type: 'error', text: err.message })
    }
  }

  const isRunning = pipelineStatus.status === 'running'

  const donutData = metrics
    ? [
        { name: 'Valid Cleaned', value: metrics.valid_records || 0 },
        { name: 'Schema Errors', value: metrics.schema_errors || 0 },
        { name: 'Duplicates Removed', value: metrics.duplicates_removed || 0 },
        { name: 'Anomalies Filtered', value: metrics.anomalies_filtered || 0 },
      ]
    : []

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Top Header & Pipeline Control Bar */}
      <header className="border-b border-slate-800 bg-slate-900/70 backdrop-blur sticky top-0 z-20">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-4 flex flex-col lg:flex-row lg:items-center lg:justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="h-10 w-10 rounded-xl bg-indigo-600/20 border border-indigo-500/40 flex items-center justify-center text-indigo-400">
              <Flame className="h-5 w-5" />
            </div>
            <div>
              <div className="flex items-center gap-2.5 flex-wrap">
                <h1 className="text-lg sm:text-xl font-bold tracking-tight text-white">
                  Public Transit Data Pipeline
                </h1>
                <span className="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-xs font-medium bg-emerald-500/15 text-emerald-300 border border-emerald-500/30">
                  <Sparkles className="h-3.5 w-3.5" />
                  Engine: Apache Spark RDD
                </span>
              </div>
              <p className="text-xs text-slate-400 mt-0.5">
                Large-scale ingestion, schema validation, deduplication &amp; anomaly quarantine
              </p>
            </div>
          </div>

          {/* Controls */}
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="flex items-center gap-2 bg-slate-800/80 border border-slate-700 rounded-lg px-2.5 py-1.5">
              <label className="text-xs text-slate-400">Rows</label>
              <input
                type="number"
                min={100}
                max={1000000}
                step={5000}
                value={rowsInput}
                onChange={(e) => setRowsInput(e.target.value)}
                className="w-20 bg-transparent text-xs text-white focus:outline-none font-mono"
              />
              <span className="text-slate-600">|</span>
              <label className="text-xs text-slate-400">Noise %</label>
              <input
                type="number"
                min={0}
                max={90}
                step={5}
                value={noiseInput}
                onChange={(e) => setNoiseInput(e.target.value)}
                className="w-12 bg-transparent text-xs text-white focus:outline-none font-mono"
              />
            </div>

            <button
              onClick={handleGenerateData}
              disabled={generating || isRunning}
              className="inline-flex items-center gap-1.5 px-3 py-2 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 disabled:opacity-50 transition"
            >
              {generating ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Database className="h-3.5 w-3.5 text-indigo-400" />
              )}
              Generate Data
            </button>

            <input
              ref={fileInputRef}
              type="file"
              accept=".csv"
              onChange={handleUploadCsv}
              className="hidden"
            />
            <button
              onClick={() => fileInputRef.current?.click()}
              disabled={uploading || isRunning}
              className="inline-flex items-center gap-1.5 px-3 py-2 rounded-lg text-xs font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 disabled:opacity-50 transition"
            >
              {uploading ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Upload className="h-3.5 w-3.5 text-sky-400" />
              )}
              Upload CSV
            </button>

            <button
              onClick={handleRunPipeline}
              disabled={isRunning}
              className="inline-flex items-center gap-2 px-4 py-2 rounded-lg text-xs font-semibold bg-indigo-600 hover:bg-indigo-500 text-white shadow-lg shadow-indigo-600/20 disabled:opacity-60 transition"
            >
              {isRunning ? (
                <>
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                  Running ({pipelineStatus.elapsed_seconds}s)
                </>
              ) : (
                <>
                  <Play className="h-3.5 w-3.5 fill-current" />
                  Run Spark RDD Pipeline
                </>
              )}
            </button>
          </div>
        </div>
      </header>

      <main className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-6 space-y-6">
        {bannerMsg && (
          <div
            className={`px-4 py-3 rounded-xl border text-sm flex items-center justify-between ${
              bannerMsg.type === 'error'
                ? 'bg-rose-500/10 border-rose-500/30 text-rose-300'
                : bannerMsg.type === 'success'
                ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300'
                : 'bg-sky-500/10 border-sky-500/30 text-sky-300'
            }`}
          >
            <span>{bannerMsg.text}</span>
            <button
              onClick={() => setBannerMsg(null)}
              className="text-xs opacity-70 hover:opacity-100 ml-4"
            >
              Dismiss
            </button>
          </div>
        )}

        {!metrics ? (
          <div className="rounded-2xl border border-dashed border-slate-800 bg-slate-900/40 p-12 text-center space-y-3">
            <div className="mx-auto h-12 w-12 rounded-full bg-indigo-500/10 border border-indigo-500/30 flex items-center justify-center text-indigo-400">
              <Activity className="h-6 w-6" />
            </div>
            <h2 className="text-lg font-semibold text-white">No Pipeline Run Detected Yet</h2>
            <p className="text-sm text-slate-400 max-w-md mx-auto">
              Click <span className="text-slate-200 font-medium">Generate Data</span> (or upload your own CSV) and then click{' '}
              <span className="text-indigo-400 font-medium">Run Spark RDD Pipeline</span> to execute the PySpark RDD cleaning and analytics job.
            </p>
          </div>
        ) : (
          <>
            {/* Top Row: Data Quality KPI Cards */}
            <section className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-4">
              <KpiCard
                title="Total Raw Records"
                value={metrics.total_records?.toLocaleString()}
                subtitle="Ingested via SparkContext"
                icon={<Database className="h-4 w-4 text-sky-400" />}
              />
              <KpiCard
                title="Valid Cleaned Records"
                value={metrics.valid_records?.toLocaleString()}
                subtitle={`${metrics.data_quality_score}% Data Quality Score`}
                icon={<CheckCircle2 className="h-4 w-4 text-emerald-400" />}
                accent="text-emerald-400"
              />
              <KpiCard
                title="Duplicates Removed"
                value={metrics.duplicates_removed?.toLocaleString()}
                subtitle="Deduplicated via reduceByKey"
                icon={<CopyCheck className="h-4 w-4 text-indigo-400" />}
              />
              <KpiCard
                title="Quarantined Records"
                value={metrics.quarantined_records?.toLocaleString()}
                subtitle={`${metrics.schema_errors} schema · ${metrics.anomalies_filtered} anomalies`}
                icon={<AlertTriangle className="h-4 w-4 text-rose-400" />}
                accent="text-rose-400"
              />
              <KpiCard
                title="Execution Time"
                value={`${metrics.execution_time_seconds}s`}
                subtitle="End-to-end RDD DAG"
                icon={<Clock className="h-4 w-4 text-amber-400" />}
              />
            </section>

            {/* Middle Grid: Interactive Analytics Charts */}
            <section className="grid grid-cols-1 lg:grid-cols-3 gap-6">
              {/* Bar Chart: Top Routes */}
              <div className="lg:col-span-2 rounded-2xl border border-slate-800 bg-slate-900/60 p-5">
                <div className="flex flex-wrap items-center justify-between gap-2 mb-4">
                  <div>
                    <h3 className="text-sm font-semibold text-white">
                      Route Performance (RDD Aggregation)
                    </h3>
                    <p className="text-xs text-slate-400">
                      Per-route ridership and congestion delay
                    </p>
                  </div>
                  <div className="inline-flex rounded-lg bg-slate-800 p-0.5 border border-slate-700">
                    <button
                      onClick={() => setRouteMetric('total_ridership')}
                      className={`px-2.5 py-1 rounded-md text-xs font-medium transition ${
                        routeMetric === 'total_ridership'
                          ? 'bg-indigo-600 text-white'
                          : 'text-slate-400 hover:text-white'
                      }`}
                    >
                      Ridership
                    </button>
                    <button
                      onClick={() => setRouteMetric('avg_delay_minutes')}
                      className={`px-2.5 py-1 rounded-md text-xs font-medium transition ${
                        routeMetric === 'avg_delay_minutes'
                          ? 'bg-indigo-600 text-white'
                          : 'text-slate-400 hover:text-white'
                      }`}
                    >
                      Avg Delay (m)
                    </button>
                  </div>
                </div>
                <div className="h-72">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={routesData}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                      <XAxis dataKey="route_id" stroke="#94a3b8" fontSize={12} />
                      <YAxis stroke="#94a3b8" fontSize={12} />
                      <Tooltip
                        contentStyle={{
                          backgroundColor: '#0f172a',
                          borderColor: '#334155',
                          borderRadius: '0.5rem',
                          color: '#f8fafc',
                        }}
                      />
                      <Bar
                        dataKey={routeMetric}
                        name={
                          routeMetric === 'total_ridership'
                            ? 'Total Ridership'
                            : 'Avg Delay (min)'
                        }
                        fill={routeMetric === 'total_ridership' ? '#6366f1' : '#f59e0b'}
                        radius={[6, 6, 0, 0]}
                      />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>

              {/* Donut Chart: Data Cleaning Breakdown */}
              <div className="rounded-2xl border border-slate-800 bg-slate-900/60 p-5">
                <h3 className="text-sm font-semibold text-white">Data Cleaning Breakdown</h3>
                <p className="text-xs text-slate-400 mb-4">
                  Spark Accumulator counts across stages
                </p>
                <div className="h-72">
                  <ResponsiveContainer width="100%" height="100%">
                    <PieChart>
                      <Pie
                        data={donutData}
                        dataKey="value"
                        nameKey="name"
                        cx="50%"
                        cy="46%"
                        innerRadius={55}
                        outerRadius={85}
                        paddingAngle={3}
                      >
                        {donutData.map((_, idx) => (
                          <Cell key={idx} fill={DONUT_COLORS[idx % DONUT_COLORS.length]} />
                        ))}
                      </Pie>
                      <Tooltip
                        contentStyle={{
                          backgroundColor: '#0f172a',
                          borderColor: '#334155',
                          borderRadius: '0.5rem',
                          color: '#f8fafc',
                        }}
                      />
                      <Legend wrapperStyle={{ fontSize: '12px' }} />
                    </PieChart>
                  </ResponsiveContainer>
                </div>
              </div>

              {/* Area Chart: Peak-Hour Demand & Delay */}
              <div className="lg:col-span-3 rounded-2xl border border-slate-800 bg-slate-900/60 p-5">
                <div className="mb-4">
                  <h3 className="text-sm font-semibold text-white">
                    24-Hour Peak Demand &amp; Congestion Analysis
                  </h3>
                  <p className="text-xs text-slate-400">
                    Hourly passenger volume and average delay computed via reduceByKey
                  </p>
                </div>
                <div className="h-72">
                  <ResponsiveContainer width="100%" height="100%">
                    <AreaChart data={peakHoursData}>
                      <defs>
                        <linearGradient id="paxGrad" x1="0" y1="0" x2="0" y2="1">
                          <stop offset="5%" stopColor="#10b981" stopOpacity={0.35} />
                          <stop offset="95%" stopColor="#10b981" stopOpacity={0} />
                        </linearGradient>
                      </defs>
                      <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                      <XAxis dataKey="hour_label" stroke="#94a3b8" fontSize={11} />
                      <YAxis yAxisId="left" stroke="#94a3b8" fontSize={12} />
                      <YAxis
                        yAxisId="right"
                        orientation="right"
                        stroke="#f59e0b"
                        fontSize={12}
                      />
                      <Tooltip
                        contentStyle={{
                          backgroundColor: '#0f172a',
                          borderColor: '#334155',
                          borderRadius: '0.5rem',
                          color: '#f8fafc',
                        }}
                      />
                      <Legend wrapperStyle={{ fontSize: '12px' }} />
                      <Area
                        yAxisId="left"
                        type="monotone"
                        dataKey="total_passengers"
                        name="Total Passengers"
                        stroke="#10b981"
                        fill="url(#paxGrad)"
                        strokeWidth={2}
                      />
                      <Area
                        yAxisId="right"
                        type="monotone"
                        dataKey="avg_delay_minutes"
                        name="Avg Delay (min)"
                        stroke="#f59e0b"
                        fill="transparent"
                        strokeWidth={2}
                      />
                    </AreaChart>
                  </ResponsiveContainer>
                </div>
              </div>
            </section>

            {/* Bottom Section: Data Inspector Table */}
            <section className="rounded-2xl border border-slate-800 bg-slate-900/60 overflow-hidden">
              <div className="p-5 border-b border-slate-800 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
                <div className="inline-flex rounded-lg bg-slate-800 p-1 border border-slate-700 self-start">
                  <button
                    onClick={() => {
                      setRecordTab('cleaned')
                      setPage(1)
                    }}
                    className={`px-3 py-1.5 rounded-md text-xs font-medium transition ${
                      recordTab === 'cleaned'
                        ? 'bg-emerald-600 text-white'
                        : 'text-slate-400 hover:text-white'
                    }`}
                  >
                    Cleaned Records
                  </button>
                  <button
                    onClick={() => {
                      setRecordTab('quarantine')
                      setPage(1)
                    }}
                    className={`px-3 py-1.5 rounded-md text-xs font-medium transition ${
                      recordTab === 'quarantine'
                        ? 'bg-rose-600 text-white'
                        : 'text-slate-400 hover:text-white'
                    }`}
                  >
                    Quarantined Records
                  </button>
                </div>

                <div className="relative w-full sm:w-72">
                  <Search className="h-4 w-4 text-slate-400 absolute left-3 top-1/2 -translate-y-1/2" />
                  <input
                    type="text"
                    placeholder="Filter by route_id or reason..."
                    value={searchQuery}
                    onChange={(e) => {
                      setSearchQuery(e.target.value)
                      setPage(1)
                    }}
                    className="w-full pl-9 pr-3 py-1.5 rounded-lg bg-slate-800 border border-slate-700 text-xs text-white placeholder-slate-400 focus:outline-none focus:border-indigo-500"
                  />
                </div>
              </div>

              <div className="overflow-x-auto">
                {recordTab === 'cleaned' ? (
                  <table className="w-full text-left text-xs">
                    <thead className="bg-slate-800/70 text-slate-300 uppercase tracking-wider">
                      <tr>
                        <th className="px-4 py-3">Trip ID</th>
                        <th className="px-4 py-3">Route</th>
                        <th className="px-4 py-3">Stop</th>
                        <th className="px-4 py-3">Timestamp</th>
                        <th className="px-4 py-3">GPS (Lat, Lon)</th>
                        <th className="px-4 py-3">Passengers</th>
                        <th className="px-4 py-3">Fare</th>
                        <th className="px-4 py-3">Delay</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/80">
                      {recordsPayload.records.map((r, i) => (
                        <tr key={r.trip_id || i} className="hover:bg-slate-800/40">
                          <td className="px-4 py-2.5 font-mono text-slate-200">{r.trip_id}</td>
                          <td className="px-4 py-2.5 font-medium text-indigo-300">{r.route_id}</td>
                          <td className="px-4 py-2.5 text-slate-300">{r.stop_id}</td>
                          <td className="px-4 py-2.5 text-slate-400 font-mono">{r.timestamp}</td>
                          <td className="px-4 py-2.5 text-slate-400 font-mono">
                            {r.latitude}, {r.longitude}
                          </td>
                          <td className="px-4 py-2.5 text-slate-200">{r.passenger_count}</td>
                          <td className="px-4 py-2.5 text-emerald-300">${r.fare_amount}</td>
                          <td className="px-4 py-2.5 text-amber-300">{r.delay_minutes}m</td>
                        </tr>
                      ))}
                      {recordsPayload.records.length === 0 && (
                        <tr>
                          <td colSpan={8} className="px-4 py-8 text-center text-slate-400">
                            No matching cleaned records found.
                          </td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                ) : (
                  <table className="w-full text-left text-xs">
                    <thead className="bg-slate-800/70 text-slate-300 uppercase tracking-wider">
                      <tr>
                        <th className="px-4 py-3">Rejection Reason</th>
                        <th className="px-4 py-3">Trip ID</th>
                        <th className="px-4 py-3">Route</th>
                        <th className="px-4 py-3">Details / Raw Payload</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/80">
                      {recordsPayload.records.map((r, i) => (
                        <tr key={i} className="hover:bg-slate-800/40">
                          <td className="px-4 py-2.5 whitespace-nowrap">
                            <span
                              className={`inline-flex px-2 py-0.5 rounded-md border text-[11px] font-medium ${getReasonBadgeClass(
                                r.rejection_reason
                              )}`}
                            >
                              {r.rejection_reason}
                            </span>
                          </td>
                          <td className="px-4 py-2.5 font-mono text-slate-200">
                            {r.trip_id || '—'}
                          </td>
                          <td className="px-4 py-2.5 text-slate-300">{r.route_id || '—'}</td>
                          <td className="px-4 py-2.5 font-mono text-slate-400 max-w-xl truncate">
                            {r.raw_record
                              ? r.raw_record
                              : `lat=${r.latitude}, lon=${r.longitude}, pax=${r.passenger_count}, fare=${r.fare_amount}, delay=${r.delay_minutes}`}
                          </td>
                        </tr>
                      ))}
                      {recordsPayload.records.length === 0 && (
                        <tr>
                          <td colSpan={4} className="px-4 py-8 text-center text-slate-400">
                            No matching quarantined records found.
                          </td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                )}
              </div>

              {/* Pagination */}
              <div className="px-5 py-3 border-t border-slate-800 flex items-center justify-between text-xs text-slate-400">
                <span>
                  Showing page {page} of {recordsPayload.total_pages} ({recordsPayload.total} sampled rows)
                </span>
                <div className="flex items-center gap-2">
                  <button
                    onClick={() => setPage((p) => Math.max(1, p - 1))}
                    disabled={page <= 1}
                    className="p-1.5 rounded-lg bg-slate-800 border border-slate-700 disabled:opacity-40 hover:bg-slate-700"
                  >
                    <ChevronLeft className="h-4 w-4" />
                  </button>
                  <button
                    onClick={() => setPage((p) => Math.min(recordsPayload.total_pages, p + 1))}
                    disabled={page >= recordsPayload.total_pages}
                    className="p-1.5 rounded-lg bg-slate-800 border border-slate-700 disabled:opacity-40 hover:bg-slate-700"
                  >
                    <ChevronRight className="h-4 w-4" />
                  </button>
                </div>
              </div>
            </section>
          </>
        )}
      </main>
    </div>
  )
}

function KpiCard({ title, value, subtitle, icon, accent = 'text-white' }) {
  return (
    <div className="rounded-2xl border border-slate-800 bg-slate-900/60 p-4 flex flex-col justify-between">
      <div className="flex items-center justify-between">
        <span className="text-xs font-medium text-slate-400">{title}</span>
        <div className="p-1.5 rounded-lg bg-slate-800/80 border border-slate-700/80">
          {icon}
        </div>
      </div>
      <div className="mt-3">
        <div className={`text-2xl font-bold tracking-tight ${accent}`}>{value ?? '—'}</div>
        <div className="text-[11px] text-slate-400 mt-1">{subtitle}</div>
      </div>
    </div>
  )
}
