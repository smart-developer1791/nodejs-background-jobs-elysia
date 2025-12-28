// =============================================================================
// BACKGROUND JOBS SERVER
// =============================================================================
// A lightweight background job processing server with queue management
// Features:
//   - Job queue with priority support
//   - Configurable retry logic with exponential backoff
//   - Cron-like scheduled jobs
//   - Real-time monitoring dashboard
//   - Worker pool simulation
//   - Job history and statistics
//
// Technology Stack:
//   - Runtime: Node.js (via @elysiajs/node adapter)
//   - Framework: Elysia.js
//   - Frontend: Tailwind CSS (CDN)
//   - Scheduling: Built-in timers
// =============================================================================

import { Elysia, t } from 'elysia'
import { node } from '@elysiajs/node'
import { html } from '@elysiajs/html'
import { EventEmitter } from 'events'

// =============================================================================
// CONFIGURATION
// =============================================================================

/**
 * Server port configuration
 */
const PORT = Number(process.env.PORT) || 7070

/**
 * Number of concurrent workers
 */
const WORKER_COUNT = 3

/**
 * Default max retry attempts
 */
const DEFAULT_MAX_RETRIES = 3

/**
 * Base delay for exponential backoff (ms)
 */
const RETRY_BASE_DELAY = 1000

/**
 * Job processing interval (ms)
 */
const SCHEDULER_INTERVAL = 500

// =============================================================================
// TYPE DEFINITIONS
// =============================================================================

/**
 * Possible job statuses
 */
type JobStatus = 'pending' | 'scheduled' | 'running' | 'completed' | 'failed' | 'cancelled'

/**
 * Job priority levels
 */
type JobPriority = 'low' | 'normal' | 'high' | 'critical'

/**
 * Job definition interface
 * Properties with `| undefined` support exactOptionalPropertyTypes
 */
interface Job {
  id: number
  type: string
  payload: Record<string, any>
  status: JobStatus
  priority: JobPriority
  attempts: number
  maxRetries: number
  createdAt: number
  runAt: number
  startedAt?: number | undefined
  completedAt?: number | undefined
  duration?: number | undefined
  lastError?: string | undefined
  result?: any
}

/**
 * Cron job definition
 */
interface CronJob {
  id: string
  name: string
  schedule: string
  jobType: string
  payload: Record<string, any>
  enabled: boolean
  lastRun?: number | undefined
  nextRun: number
  runCount: number
}

/**
 * Worker state
 */
interface WorkerState {
  id: number
  busy: boolean
  currentJob?: number | undefined
  processedCount: number
  failedCount: number
}

/**
 * Server statistics
 */
interface Stats {
  totalEnqueued: number
  totalCompleted: number
  totalFailed: number
  totalRetries: number
  avgProcessingTime: number
  startTime: number
}

/**
 * Options for creating a job
 */
interface CreateJobOptions {
  priority?: JobPriority | undefined
  maxRetries?: number | undefined
  delay?: number | undefined
}

// =============================================================================
// IN-MEMORY STATE
// =============================================================================

// Job ID counter
let jobIdCounter = 0

// Job queues and storage
const queue: Job[] = []
const activeJobs = new Map<number, Job>()
const completedJobs: Job[] = []
const failedJobs: Job[] = []

// Worker pool
const workers: WorkerState[] = []

// Cron jobs registry
const cronJobs = new Map<string, CronJob>()

// Event emitter for job lifecycle
const events = new EventEmitter()

// Statistics
const stats: Stats = {
  totalEnqueued: 0,
  totalCompleted: 0,
  totalFailed: 0,
  totalRetries: 0,
  avgProcessingTime: 0,
  startTime: Date.now()
}

// =============================================================================
// HELPER FUNCTIONS
// =============================================================================

/**
 * Generates unique job ID
 */
const generateJobId = (): number => ++jobIdCounter

/**
 * Gets priority weight for sorting
 * Higher weight = higher priority
 */
const getPriorityWeight = (priority: JobPriority): number => {
  const weights: Record<JobPriority, number> = {
    low: 1,
    normal: 2,
    high: 3,
    critical: 4
  }
  return weights[priority]
}

/**
 * Sorts queue by priority and scheduled time
 */
const sortQueue = (): void => {
  queue.sort((a, b) => {
    // First by priority (higher first)
    const priorityDiff = getPriorityWeight(b.priority) - getPriorityWeight(a.priority)
    if (priorityDiff !== 0) return priorityDiff
    // Then by scheduled time (earlier first)
    return a.runAt - b.runAt
  })
}

/**
 * Calculates exponential backoff delay
 */
const getRetryDelay = (attempts: number): number => {
  return RETRY_BASE_DELAY * Math.pow(2, attempts - 1)
}

/**
 * Parses simple cron expression and returns next run time
 * Supports: every minute, every N minutes, every hour
 */
const getNextRunTime = (schedule: string): number => {
  const now = Date.now()
  const parts = schedule.split(' ')
  
  // Every minute
  if (schedule === '* * * * *') {
    return now + 60_000
  }
  
  // Every N minutes (e.g., "*/5 * * * *")
  if (parts[0] && parts[0].startsWith('*/')) {
    const minutes = parseInt(parts[0].slice(2))
    return now + minutes * 60_000
  }
  
  // Every hour
  if (schedule === '0 * * * *') {
    return now + 3600_000
  }
  
  // Default: every minute
  return now + 60_000
}

/**
 * Simulates job processing
 * In production, this would dispatch to actual job handlers
 */
const processJob = async (job: Job): Promise<{ success: boolean; result?: any; error?: string }> => {
  // Simulate variable processing time (500ms - 3000ms)
  const processingTime = 500 + Math.random() * 2500
  await new Promise(resolve => setTimeout(resolve, processingTime))
  
  // Simulate random failures (20% chance)
  if (Math.random() < 0.2) {
    const errors = [
      'Connection timeout',
      'Resource not found',
      'Rate limit exceeded',
      'Internal processing error',
      'Validation failed'
    ]
    throw new Error(errors[Math.floor(Math.random() * errors.length)])
  }
  
  // Return simulated result based on job type
  const results: Record<string, any> = {
    'email:send': { messageId: `msg_${Date.now()}`, delivered: true },
    'report:generate': { reportId: `rpt_${Date.now()}`, pages: Math.floor(Math.random() * 50) + 1 },
    'data:sync': { recordsSynced: Math.floor(Math.random() * 1000), conflicts: 0 },
    'image:process': { width: 1920, height: 1080, format: 'webp' },
    'notification:push': { sent: true, recipients: Math.floor(Math.random() * 100) },
    'cleanup:temp': { filesDeleted: Math.floor(Math.random() * 50), bytesFreed: Math.floor(Math.random() * 1000000) },
    'webhook:call': { statusCode: 200, responseTime: Math.floor(Math.random() * 500) },
    'cache:warm': { keysWarmed: Math.floor(Math.random() * 200), hitRate: 0.95 }
  }
  
  return {
    success: true,
    result: results[job.type] || { processed: true, timestamp: Date.now() }
  }
}

/**
 * Creates a new job object
 */
const createJob = (
  type: string,
  payload: Record<string, any> = {},
  options: CreateJobOptions = {}
): Job => {
  const now = Date.now()
  const delay = options.delay ?? 0
  
  return {
    id: generateJobId(),
    type,
    payload,
    status: delay > 0 ? 'scheduled' : 'pending',
    priority: options.priority ?? 'normal',
    attempts: 0,
    maxRetries: options.maxRetries ?? DEFAULT_MAX_RETRIES,
    createdAt: now,
    runAt: now + delay
  }
}

/**
 * Enqueues a job for processing
 */
const enqueueJob = (job: Job): Job => {
  queue.push(job)
  sortQueue()
  stats.totalEnqueued++
  events.emit('job:enqueued', job)
  console.log(`[QUEUE] Job #${job.id} (${job.type}) enqueued`)
  return job
}

/**
 * Updates running average for processing time
 */
const updateAvgProcessingTime = (duration: number): void => {
  const totalProcessed = stats.totalCompleted + stats.totalFailed
  if (totalProcessed === 0) {
    stats.avgProcessingTime = duration
  } else {
    stats.avgProcessingTime = Math.round(
      (stats.avgProcessingTime * totalProcessed + duration) / (totalProcessed + 1)
    )
  }
}

// =============================================================================
// WORKER POOL
// =============================================================================

/**
 * Initializes worker pool
 */
const initWorkers = (): void => {
  for (let i = 0; i < WORKER_COUNT; i++) {
    workers.push({
      id: i + 1,
      busy: false,
      currentJob: undefined,
      processedCount: 0,
      failedCount: 0
    })
  }
  console.log(`[WORKERS] Initialized ${WORKER_COUNT} workers`)
}

/**
 * Finds an available worker
 */
const getAvailableWorker = (): WorkerState | undefined => {
  return workers.find(w => !w.busy)
}

/**
 * Processes a job with a worker
 */
const runJobWithWorker = async (worker: WorkerState, job: Job): Promise<void> => {
  worker.busy = true
  worker.currentJob = job.id
  
  job.status = 'running'
  job.startedAt = Date.now()
  job.attempts++
  
  activeJobs.set(job.id, job)
  events.emit('job:started', job)
  console.log(`[WORKER ${worker.id}] Processing job #${job.id} (${job.type}), attempt ${job.attempts}`)
  
  try {
    const result = await processJob(job)
    
    // Job completed successfully
    const completedAt = Date.now()
    job.status = 'completed'
    job.completedAt = completedAt
    job.duration = completedAt - (job.startedAt ?? completedAt)
    job.result = result.result
    
    activeJobs.delete(job.id)
    completedJobs.unshift(job)
    if (completedJobs.length > 100) completedJobs.pop()
    
    stats.totalCompleted++
    worker.processedCount++
    updateAvgProcessingTime(job.duration)
    
    events.emit('job:completed', job)
    console.log(`[WORKER ${worker.id}] Job #${job.id} completed in ${job.duration}ms`)
    
  } catch (error) {
    const errorMessage = error instanceof Error ? error.message : 'Unknown error'
    job.lastError = errorMessage
    
    activeJobs.delete(job.id)
    
    if (job.attempts < job.maxRetries) {
      // Schedule retry with exponential backoff
      job.status = 'pending'
      job.runAt = Date.now() + getRetryDelay(job.attempts)
      queue.push(job)
      sortQueue()
      
      stats.totalRetries++
      events.emit('job:retry', job)
      console.log(`[WORKER ${worker.id}] Job #${job.id} failed, retrying in ${getRetryDelay(job.attempts)}ms (attempt ${job.attempts}/${job.maxRetries})`)
      
    } else {
      // Max retries exceeded
      const completedAt = Date.now()
      job.status = 'failed'
      job.completedAt = completedAt
      job.duration = completedAt - (job.startedAt ?? completedAt)
      
      failedJobs.unshift(job)
      if (failedJobs.length > 100) failedJobs.pop()
      
      stats.totalFailed++
      worker.failedCount++
      updateAvgProcessingTime(job.duration)
      
      events.emit('job:failed', job)
      console.log(`[WORKER ${worker.id}] Job #${job.id} failed permanently: ${errorMessage}`)
    }
  }
  
  worker.busy = false
  worker.currentJob = undefined
}

// =============================================================================
// SCHEDULER
// =============================================================================

/**
 * Main scheduler loop
 * Picks jobs from queue and assigns to available workers
 */
const startScheduler = (): void => {
  setInterval(() => {
    const now = Date.now()
    
    // Process ready jobs
    for (let i = queue.length - 1; i >= 0; i--) {
      const job = queue[i]
      
      // Guard against undefined (TypeScript strict mode)
      if (!job) continue
      
      // Skip if not ready to run
      if (job.runAt > now) continue
      
      // Find available worker
      const worker = getAvailableWorker()
      if (!worker) break // No workers available
      
      // Remove from queue and process
      queue.splice(i, 1)
      runJobWithWorker(worker, job)
    }
  }, SCHEDULER_INTERVAL)
  
  console.log(`[SCHEDULER] Started with ${SCHEDULER_INTERVAL}ms interval`)
}

// =============================================================================
// CRON SCHEDULER
// =============================================================================

/**
 * Registers a cron job
 */
const registerCronJob = (
  id: string,
  name: string,
  schedule: string,
  jobType: string,
  payload: Record<string, any> = {}
): CronJob => {
  const cronJob: CronJob = {
    id,
    name,
    schedule,
    jobType,
    payload,
    enabled: true,
    lastRun: undefined,
    nextRun: getNextRunTime(schedule),
    runCount: 0
  }
  cronJobs.set(id, cronJob)
  console.log(`[CRON] Registered: ${name} (${schedule})`)
  return cronJob
}

/**
 * Cron scheduler loop
 */
const startCronScheduler = (): void => {
  setInterval(() => {
    const now = Date.now()
    
    cronJobs.forEach((cronJob) => {
      if (!cronJob.enabled) return
      if (cronJob.nextRun > now) return
      
      // Create and enqueue job
      const job = createJob(cronJob.jobType, {
        ...cronJob.payload,
        _cron: cronJob.id
      })
      enqueueJob(job)
      
      // Update cron state
      cronJob.lastRun = now
      cronJob.nextRun = getNextRunTime(cronJob.schedule)
      cronJob.runCount++
      
      console.log(`[CRON] Triggered: ${cronJob.name}`)
    })
  }, 10_000) // Check every 10 seconds
  
  console.log('[CRON] Scheduler started')
}

// =============================================================================
// INITIALIZE WORKERS & SCHEDULERS
// =============================================================================

initWorkers()
startScheduler()
startCronScheduler()

// Register some default cron jobs
registerCronJob('cleanup', 'Temp Cleanup', '*/5 * * * *', 'cleanup:temp', { path: '/tmp' })
registerCronJob('healthcheck', 'Health Check', '* * * * *', 'webhook:call', { url: '/health' })

// =============================================================================
// UI HTML TEMPLATE
// =============================================================================

const dashboardHTML = `
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Background Jobs Server</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <script>
    tailwind.config = {
      theme: {
        extend: {
          colors: {
            dark: { 800: '#1e293b', 900: '#0f172a', 950: '#020617' }
          }
        }
      }
    }
  </script>
  <style>
    .gradient-bg { background: linear-gradient(135deg, #0f172a 0%, #1e1b4b 50%, #0f172a 100%); }
    .glass { background: rgba(255, 255, 255, 0.03); backdrop-filter: blur(10px); }
    .status-pending { background: rgba(234, 179, 8, 0.2); color: #eab308; }
    .status-scheduled { background: rgba(99, 102, 241, 0.2); color: #6366f1; }
    .status-running { background: rgba(59, 130, 246, 0.2); color: #3b82f6; }
    .status-completed { background: rgba(34, 197, 94, 0.2); color: #22c55e; }
    .status-failed { background: rgba(239, 68, 68, 0.2); color: #ef4444; }
    .priority-low { color: #64748b; }
    .priority-normal { color: #94a3b8; }
    .priority-high { color: #f59e0b; }
    .priority-critical { color: #ef4444; }
    .scrollbar-thin::-webkit-scrollbar { width: 6px; }
    .scrollbar-thin::-webkit-scrollbar-track { background: rgba(255,255,255,0.05); }
    .scrollbar-thin::-webkit-scrollbar-thumb { background: rgba(255,255,255,0.2); border-radius: 3px; }
    @keyframes pulse-fast { 0%, 100% { opacity: 1; } 50% { opacity: 0.5; } }
    .animate-pulse-fast { animation: pulse-fast 1s infinite; }
  </style>
</head>
<body class="gradient-bg min-h-screen text-slate-200">
  
  <!-- Header -->
  <header class="border-b border-slate-800">
    <div class="max-w-7xl mx-auto px-6 py-4 flex items-center justify-between">
      <div class="flex items-center gap-3">
        <span class="text-3xl">⚙️</span>
        <div>
          <h1 class="text-xl font-bold text-white">Background Jobs Server</h1>
          <p class="text-sm text-slate-500">Queue & Worker Management</p>
        </div>
      </div>
      <div class="flex items-center gap-4">
        <div class="flex items-center gap-2 px-3 py-1.5 bg-slate-800 rounded-full text-sm">
          <span class="text-slate-400">Workers:</span>
          <span id="workersStatus" class="font-mono">0/0</span>
        </div>
        <span class="flex items-center gap-2 px-3 py-1.5 bg-emerald-500/10 text-emerald-400 rounded-full text-sm">
          <span class="w-2 h-2 bg-emerald-400 rounded-full animate-pulse"></span>
          Running
        </span>
      </div>
    </div>
  </header>

  <main class="max-w-7xl mx-auto px-6 py-8">
    
    <!-- Stats Bar -->
    <div class="grid grid-cols-2 md:grid-cols-5 gap-4 mb-6">
      <div class="glass rounded-xl border border-slate-800 p-4 text-center">
        <div id="statTotal" class="text-2xl font-bold text-indigo-400">0</div>
        <div class="text-xs text-slate-500">Total Enqueued</div>
      </div>
      <div class="glass rounded-xl border border-slate-800 p-4 text-center">
        <div id="statQueued" class="text-2xl font-bold text-amber-400">0</div>
        <div class="text-xs text-slate-500">In Queue</div>
      </div>
      <div class="glass rounded-xl border border-slate-800 p-4 text-center">
        <div id="statActive" class="text-2xl font-bold text-blue-400">0</div>
        <div class="text-xs text-slate-500">Active</div>
      </div>
      <div class="glass rounded-xl border border-slate-800 p-4 text-center">
        <div id="statCompleted" class="text-2xl font-bold text-emerald-400">0</div>
        <div class="text-xs text-slate-500">Completed</div>
      </div>
      <div class="glass rounded-xl border border-slate-800 p-4 text-center">
        <div id="statFailed" class="text-2xl font-bold text-red-400">0</div>
        <div class="text-xs text-slate-500">Failed</div>
      </div>
    </div>

    <div class="grid lg:grid-cols-3 gap-6">
      
      <!-- Left Column: Enqueue Jobs -->
      <div class="space-y-6">
        
        <!-- Enqueue Card -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>📤</span> Enqueue Job
          </h2>
          
          <!-- Quick Job Types -->
          <div class="mb-4">
            <label class="block text-sm text-slate-500 mb-2">Quick Actions</label>
            <div class="grid grid-cols-2 gap-2">
              <button onclick="quickEnqueue('email:send')" class="px-3 py-2 text-sm bg-slate-800 hover:bg-slate-700 rounded-lg transition-all text-left">
                📧 Send Email
              </button>
              <button onclick="quickEnqueue('report:generate')" class="px-3 py-2 text-sm bg-slate-800 hover:bg-slate-700 rounded-lg transition-all text-left">
                📊 Generate Report
              </button>
              <button onclick="quickEnqueue('data:sync')" class="px-3 py-2 text-sm bg-slate-800 hover:bg-slate-700 rounded-lg transition-all text-left">
                🔄 Sync Data
              </button>
              <button onclick="quickEnqueue('image:process')" class="px-3 py-2 text-sm bg-slate-800 hover:bg-slate-700 rounded-lg transition-all text-left">
                🖼️ Process Image
              </button>
              <button onclick="quickEnqueue('notification:push')" class="px-3 py-2 text-sm bg-slate-800 hover:bg-slate-700 rounded-lg transition-all text-left">
                🔔 Push Notification
              </button>
              <button onclick="quickEnqueue('cache:warm')" class="px-3 py-2 text-sm bg-slate-800 hover:bg-slate-700 rounded-lg transition-all text-left">
                🔥 Warm Cache
              </button>
            </div>
          </div>
          
          <!-- Bulk Actions -->
          <div class="mb-4">
            <label class="block text-sm text-slate-500 mb-2">Bulk Enqueue</label>
            <div class="flex gap-2">
              <button onclick="bulkEnqueue(5)" class="flex-1 px-3 py-2 text-sm bg-indigo-500/20 hover:bg-indigo-500/30 text-indigo-300 rounded-lg">
                +5 Jobs
              </button>
              <button onclick="bulkEnqueue(10)" class="flex-1 px-3 py-2 text-sm bg-indigo-500/20 hover:bg-indigo-500/30 text-indigo-300 rounded-lg">
                +10 Jobs
              </button>
              <button onclick="bulkEnqueue(20)" class="flex-1 px-3 py-2 text-sm bg-purple-500/20 hover:bg-purple-500/30 text-purple-300 rounded-lg">
                +20 Jobs
              </button>
            </div>
          </div>
          
          <!-- Custom Job -->
          <div class="border-t border-slate-800 pt-4 mt-4">
            <label class="block text-sm text-slate-500 mb-2">Custom Job</label>
            <input type="text" id="jobType" placeholder="Job type (e.g., email:send)"
              class="w-full px-3 py-2 mb-2 bg-slate-900/50 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:ring-2 focus:ring-indigo-500">
            <select id="jobPriority"
              class="w-full px-3 py-2 mb-2 bg-slate-900/50 border border-slate-700 rounded-lg text-white text-sm focus:outline-none focus:ring-2 focus:ring-indigo-500">
              <option value="low">Low Priority</option>
              <option value="normal" selected>Normal Priority</option>
              <option value="high">High Priority</option>
              <option value="critical">Critical Priority</option>
            </select>
            <button onclick="enqueueCustom()" class="w-full py-2 bg-gradient-to-r from-indigo-500 to-purple-500 hover:from-indigo-600 hover:to-purple-600 text-white font-semibold rounded-lg transition-all">
              Add to Queue
            </button>
          </div>
        </div>

        <!-- Workers Status -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>👷</span> Workers
          </h2>
          <div id="workersList" class="space-y-2"></div>
        </div>

        <!-- Cron Jobs -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>🕐</span> Scheduled Jobs
          </h2>
          <div id="cronList" class="space-y-2 text-sm"></div>
        </div>
      </div>
      
      <!-- Middle Column: Queue & Active -->
      <div class="space-y-6">
        
        <!-- Queue -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>📋</span> Queue
            <span id="queueCount" class="ml-auto text-sm bg-slate-800 px-2 py-1 rounded-full">0</span>
          </h2>
          <div id="queueList" class="space-y-2 max-h-64 overflow-y-auto scrollbar-thin">
            <div class="text-slate-500 text-sm text-center py-4">Queue is empty</div>
          </div>
        </div>
        
        <!-- Active Jobs -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>🔄</span> Active
            <span id="activeCount" class="ml-auto text-sm bg-blue-500/20 text-blue-400 px-2 py-1 rounded-full">0</span>
          </h2>
          <div id="activeList" class="space-y-2 max-h-48 overflow-y-auto scrollbar-thin">
            <div class="text-slate-500 text-sm text-center py-4">No active jobs</div>
          </div>
        </div>
      </div>
      
      <!-- Right Column: Completed & Failed -->
      <div class="space-y-6">
        
        <!-- Completed -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>✅</span> Completed
            <span id="completedCount" class="ml-auto text-sm bg-emerald-500/20 text-emerald-400 px-2 py-1 rounded-full">0</span>
          </h2>
          <div id="completedList" class="space-y-2 max-h-48 overflow-y-auto scrollbar-thin">
            <div class="text-slate-500 text-sm text-center py-4">No completed jobs</div>
          </div>
        </div>
        
        <!-- Failed -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>❌</span> Failed
            <span id="failedCount" class="ml-auto text-sm bg-red-500/20 text-red-400 px-2 py-1 rounded-full">0</span>
          </h2>
          <div id="failedList" class="space-y-2 max-h-48 overflow-y-auto scrollbar-thin">
            <div class="text-slate-500 text-sm text-center py-4">No failed jobs</div>
          </div>
          <button onclick="retryAllFailed()" id="retryAllBtn" class="hidden w-full mt-4 py-2 bg-red-500/20 hover:bg-red-500/30 text-red-300 rounded-lg text-sm">
            🔄 Retry All Failed
          </button>
        </div>

        <!-- Performance -->
        <div class="glass rounded-2xl border border-slate-800 p-6">
          <h2 class="text-lg font-semibold text-white mb-4 flex items-center gap-2">
            <span>📈</span> Performance
          </h2>
          <div class="space-y-3 text-sm">
            <div class="flex justify-between">
              <span class="text-slate-500">Avg Processing Time</span>
              <span id="avgTime" class="text-slate-300">0ms</span>
            </div>
            <div class="flex justify-between">
              <span class="text-slate-500">Total Retries</span>
              <span id="totalRetries" class="text-amber-400">0</span>
            </div>
            <div class="flex justify-between">
              <span class="text-slate-500">Success Rate</span>
              <span id="successRate" class="text-emerald-400">0%</span>
            </div>
            <div class="flex justify-between">
              <span class="text-slate-500">Uptime</span>
              <span id="uptime" class="text-slate-300">0s</span>
            </div>
          </div>
        </div>
      </div>
    </div>
  </main>

  <footer class="border-t border-slate-800 mt-12">
    <div class="max-w-7xl mx-auto px-6 py-4 text-center text-sm text-slate-600">
      Background Jobs Server • Built with Elysia + Node.js
    </div>
  </footer>

  <script>
    const jobTypes = ['email:send', 'report:generate', 'data:sync', 'image:process', 'notification:push', 'cache:warm', 'webhook:call', 'cleanup:temp']
    
    async function quickEnqueue(type) {
      await fetch('/api/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ type, priority: 'normal' })
      })
      refresh()
    }
    
    async function enqueueCustom() {
      const type = document.getElementById('jobType').value || 'custom:job'
      const priority = document.getElementById('jobPriority').value
      await fetch('/api/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ type, priority })
      })
      document.getElementById('jobType').value = ''
      refresh()
    }
    
    async function bulkEnqueue(count) {
      const priorities = ['low', 'normal', 'normal', 'normal', 'high', 'critical']
      for (let i = 0; i < count; i++) {
        const type = jobTypes[Math.floor(Math.random() * jobTypes.length)]
        const priority = priorities[Math.floor(Math.random() * priorities.length)]
        await fetch('/api/jobs', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ type, priority, payload: { batch: true, index: i } })
        })
      }
      refresh()
    }
    
    async function retryAllFailed() {
      await fetch('/api/jobs/retry-failed', { method: 'POST' })
      refresh()
    }
    
    function renderJob(job, showDuration = false) {
      const priorityClass = 'priority-' + job.priority
      const statusClass = 'status-' + job.status
      const duration = showDuration && job.duration ? ' • ' + job.duration + 'ms' : ''
      const error = job.lastError ? '<div class="text-xs text-red-400 truncate">' + job.lastError + '</div>' : ''
      const attempts = job.attempts > 0 ? '<span class="text-xs text-slate-500">(' + job.attempts + '/' + job.maxRetries + ')</span>' : ''
      
      return '<div class="p-2 bg-slate-900/50 rounded-lg">' +
        '<div class="flex items-center justify-between">' +
          '<div class="flex items-center gap-2">' +
            '<span class="' + statusClass + ' px-1.5 py-0.5 rounded text-xs font-medium">' + job.status + '</span>' +
            '<span class="text-sm text-slate-300">' + job.type + '</span>' +
            attempts +
          '</div>' +
          '<span class="text-xs ' + priorityClass + '">#' + job.id + duration + '</span>' +
        '</div>' +
        error +
      '</div>'
    }
    
    function renderWorkers(workers) {
      const list = document.getElementById('workersList')
      const busyCount = workers.filter(w => w.busy).length
      document.getElementById('workersStatus').textContent = busyCount + '/' + workers.length
      document.getElementById('workersStatus').className = busyCount === workers.length ? 'font-mono text-amber-400' : 'font-mono text-emerald-400'
      
      list.innerHTML = workers.map(w => 
        '<div class="flex items-center justify-between p-2 bg-slate-900/50 rounded-lg">' +
          '<div class="flex items-center gap-2">' +
            '<span class="w-2 h-2 rounded-full ' + (w.busy ? 'bg-blue-400 animate-pulse-fast' : 'bg-slate-600') + '"></span>' +
            '<span class="text-sm">Worker ' + w.id + '</span>' +
            (w.currentJob ? '<span class="text-xs text-blue-400">#' + w.currentJob + '</span>' : '') +
          '</div>' +
          '<div class="text-xs text-slate-500">' +
            '<span class="text-emerald-400">' + w.processedCount + '</span> / ' +
            '<span class="text-red-400">' + w.failedCount + '</span>' +
          '</div>' +
        '</div>'
      ).join('')
    }
    
    function renderCronJobs(crons) {
      const list = document.getElementById('cronList')
      if (crons.length === 0) {
        list.innerHTML = '<div class="text-slate-500 text-center py-2">No scheduled jobs</div>'
        return
      }
      list.innerHTML = crons.map(c =>
        '<div class="flex items-center justify-between p-2 bg-slate-900/50 rounded-lg">' +
          '<div>' +
            '<div class="text-slate-300">' + c.name + '</div>' +
            '<div class="text-xs text-slate-500">' + c.schedule + '</div>' +
          '</div>' +
          '<div class="text-right">' +
            '<div class="text-xs text-indigo-400">' + c.runCount + ' runs</div>' +
          '</div>' +
        '</div>'
      ).join('')
    }
    
    function formatUptime(seconds) {
      if (seconds < 60) return seconds + 's'
      if (seconds < 3600) return Math.floor(seconds / 60) + 'm ' + (seconds % 60) + 's'
      return Math.floor(seconds / 3600) + 'h ' + Math.floor((seconds % 3600) / 60) + 'm'
    }
    
    async function refresh() {
      try {
        const data = await fetch('/api/state').then(r => r.json())
        
        document.getElementById('statTotal').textContent = data.stats.totalEnqueued
        document.getElementById('statQueued').textContent = data.queue.length
        document.getElementById('statActive').textContent = data.active.length
        document.getElementById('statCompleted').textContent = data.stats.totalCompleted
        document.getElementById('statFailed').textContent = data.stats.totalFailed
        
        document.getElementById('queueCount').textContent = data.queue.length
        document.getElementById('queueList').innerHTML = data.queue.length 
          ? data.queue.map(j => renderJob(j)).join('')
          : '<div class="text-slate-500 text-sm text-center py-4">Queue is empty</div>'
        
        document.getElementById('activeCount').textContent = data.active.length
        document.getElementById('activeList').innerHTML = data.active.length
          ? data.active.map(j => renderJob(j)).join('')
          : '<div class="text-slate-500 text-sm text-center py-4">No active jobs</div>'
        
        document.getElementById('completedCount').textContent = data.completed.length
        document.getElementById('completedList').innerHTML = data.completed.length
          ? data.completed.slice(0, 10).map(j => renderJob(j, true)).join('')
          : '<div class="text-slate-500 text-sm text-center py-4">No completed jobs</div>'
        
        document.getElementById('failedCount').textContent = data.failed.length
        document.getElementById('failedList').innerHTML = data.failed.length
          ? data.failed.slice(0, 10).map(j => renderJob(j, true)).join('')
          : '<div class="text-slate-500 text-sm text-center py-4">No failed jobs</div>'
        document.getElementById('retryAllBtn').classList.toggle('hidden', data.failed.length === 0)
        
        renderWorkers(data.workers)
        renderCronJobs(data.crons)
        
        document.getElementById('avgTime').textContent = data.stats.avgProcessingTime + 'ms'
        document.getElementById('totalRetries').textContent = data.stats.totalRetries
        const total = data.stats.totalCompleted + data.stats.totalFailed
        const rate = total > 0 ? Math.round((data.stats.totalCompleted / total) * 100) : 0
        document.getElementById('successRate').textContent = rate + '%'
        document.getElementById('uptime').textContent = formatUptime(data.stats.uptime)
        
      } catch (err) {
        console.error('Refresh failed:', err)
      }
    }
    
    setInterval(refresh, 1000)
    refresh()
  </script>
</body>
</html>
`

// =============================================================================
// APPLICATION SETUP
// =============================================================================

const app = new Elysia({ adapter: node() })
  .use(html())

  /**
   * GET /
   * Dashboard UI
   */
  .get('/', () => dashboardHTML)

  /**
   * GET /health
   * Health check endpoint
   */
  .get('/health', () => ({
    status: 'ok',
    uptime: process.uptime(),
    workers: {
      total: workers.length,
      busy: workers.filter(w => w.busy).length
    },
    queue: queue.length,
    timestamp: new Date().toISOString()
  }))

  /**
   * POST /api/jobs
   * Enqueue a new job
   */
  .post('/api/jobs', ({ body }) => {
    const job = createJob(
      body.type,
      body.payload ?? {},
      {
        priority: (body.priority as JobPriority) ?? undefined,
        maxRetries: body.maxRetries ?? undefined,
        delay: body.delay ?? undefined
      }
    )
    return enqueueJob(job)
  }, {
    body: t.Object({
      type: t.String(),
      payload: t.Optional(t.Record(t.String(), t.Any())),
      priority: t.Optional(t.String()),
      maxRetries: t.Optional(t.Number()),
      delay: t.Optional(t.Number())
    })
  })

  /**
   * GET /api/jobs/:id
   * Get job by ID
   */
  .get('/api/jobs/:id', ({ params, set }) => {
    const id = parseInt(params.id)
    
    const inQueue = queue.find(j => j.id === id)
    if (inQueue) return inQueue
    
    const inActive = activeJobs.get(id)
    if (inActive) return inActive
    
    const inCompleted = completedJobs.find(j => j.id === id)
    if (inCompleted) return inCompleted
    
    const inFailed = failedJobs.find(j => j.id === id)
    if (inFailed) return inFailed
    
    set.status = 404
    return { error: 'Job not found' }
  })

  /**
   * DELETE /api/jobs/:id
   * Cancel a pending job
   */
  .delete('/api/jobs/:id', ({ params, set }) => {
    const id = parseInt(params.id)
    const index = queue.findIndex(j => j.id === id)
    
    if (index === -1) {
      set.status = 404
      return { error: 'Job not found or already processing' }
    }
    
    const job = queue[index]
    
    // Guard against undefined (TypeScript strict mode)
    if (!job) {
      set.status = 404
      return { error: 'Job not found' }
    }
    
    queue.splice(index, 1)
    job.status = 'cancelled'
    return { success: true, job }
  })

  /**
   * POST /api/jobs/retry-failed
   * Retry all failed jobs
   */
  .post('/api/jobs/retry-failed', () => {
    const retried: Job[] = []
    
    while (failedJobs.length > 0) {
      const job = failedJobs.shift()
      if (job) {
        job.status = 'pending'
        job.attempts = 0
        job.runAt = Date.now()
        job.lastError = undefined
        job.result = undefined
        queue.push(job)
        retried.push(job)
      }
    }
    
    sortQueue()
    return { success: true, retriedCount: retried.length }
  })

  /**
   * GET /api/state
   * Get full server state for dashboard
   */
  .get('/api/state', () => ({
    queue: queue.slice(0, 50),
    active: [...activeJobs.values()],
    completed: completedJobs.slice(0, 20),
    failed: failedJobs.slice(0, 20),
    workers,
    crons: [...cronJobs.values()],
    stats: {
      ...stats,
      uptime: Math.floor((Date.now() - stats.startTime) / 1000)
    }
  }))

  /**
   * GET /api/stats
   * Get statistics only
   */
  .get('/api/stats', () => ({
    ...stats,
    uptime: Math.floor((Date.now() - stats.startTime) / 1000),
    queueLength: queue.length,
    activeCount: activeJobs.size
  }))

// =============================================================================
// SERVER STARTUP
// =============================================================================

app.listen(PORT, () => {
  console.log('')
  console.log('='.repeat(65))
  console.log('  ⚙️  BACKGROUND JOBS SERVER')
  console.log('='.repeat(65))
  console.log('')
  console.log('  🌐 SERVER')
  console.log('  ─'.repeat(32))
  console.log(`  URL:              http://localhost:${PORT}`)
  console.log('  Runtime:          Node.js via @elysiajs/node adapter')
  console.log('')
  console.log('  📍 ROUTES')
  console.log('  ─'.repeat(32))
  console.log('  GET  /                   Dashboard UI')
  console.log('  GET  /health             Health check')
  console.log('  POST /api/jobs           Enqueue new job')
  console.log('  GET  /api/jobs/:id       Get job by ID')
  console.log('  DEL  /api/jobs/:id       Cancel pending job')
  console.log('  POST /api/jobs/retry-failed  Retry all failed')
  console.log('  GET  /api/state          Full server state')
  console.log('  GET  /api/stats          Statistics only')
  console.log('')
  console.log('  ⚙️  CONFIGURATION')
  console.log('  ─'.repeat(32))
  console.log(`  Workers:          ${WORKER_COUNT}`)
  console.log(`  Max Retries:      ${DEFAULT_MAX_RETRIES}`)
  console.log(`  Scheduler:        ${SCHEDULER_INTERVAL}ms interval`)
  console.log(`  Retry Backoff:    Exponential (${RETRY_BASE_DELAY}ms base)`)
  console.log('')
  console.log('='.repeat(65))
  console.log('  Press Ctrl+C to stop')
  console.log('='.repeat(65))
  console.log('')
})
