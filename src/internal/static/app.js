function getStatusClass(status) {
    return 'status-' + status.toLowerCase();
}

function formatStatus(status) {
    return status.charAt(0).toUpperCase() + status.slice(1);
}

function formatUptime(uptimeMs) {
    if (!uptimeMs || uptimeMs < 1000) {
        return '0s';
    }
    const seconds = Math.floor(uptimeMs / 1000);
    const minutes = Math.floor(seconds / 60);
    const hours = Math.floor(minutes / 60);
    const days = Math.floor(hours / 24);

    if (days > 0) {
        return `${days}d ${hours % 24}h`;
    } else if (hours > 0) {
        return `${hours}h ${minutes % 60}m`;
    } else if (minutes > 0) {
        return `${minutes}m ${seconds % 60}s`;
    } else {
        return `${seconds}s`;
    }
}

function formatPorts(ports) {
    if (!ports || ports.length === 0) {
        return '';
    }
    return ports.map(p => `<span class="port-badge">:${p}</span>`).join('');
}

let currentLogEventSource = null;

function renderJobs(jobs) {
    const container = document.getElementById('jobs-container');
    if (jobs.length === 0) {
        container.innerHTML = '<div class="empty-state">No jobs running. Start a job with: <code>gold main.go</code></div>';
        return;
    }

    container.innerHTML = jobs.map(job => {
        const hasError = job.last_err && job.last_err.trim() !== '';
        const pidHtml = job.pid > 0 ? `<div class="job-info"><strong>PID:</strong> ${job.pid}</div>` : '';
        const portsHtml = (job.ports && job.ports.length > 0)
            ? `<div class="job-info"><strong>Ports:</strong> <span class="port-list">${formatPorts(job.ports)}</span></div>`
            : '';
        const uptimeHtml = job.uptime > 0
            ? `<div class="job-info"><strong>Uptime:</strong> ${formatUptime(job.uptime)}</div>`
            : '';
        const errorHtml = hasError ? `<div class="error-message">${escapeHtml(job.last_err)}</div>` : '';

        const isDaemon = job.is_daemon || job.id === 'daemon';
        const canReload = job.can_reload !== false && !isDaemon;
        const reloadEnabled = job.reload_enabled !== false && !isDaemon;
        const daemonClass = isDaemon ? ' daemon' : '';
        const daemonNameClass = isDaemon ? ' daemon-name' : '';

        const reloadStatusHtml = !isDaemon
            ? `<div class="job-info"><strong>Hot Reload:</strong> <span class="reload-status ${reloadEnabled ? 'enabled' : 'disabled'}">${reloadEnabled ? 'Enabled' : 'Disabled'}</span></div>`
            : '';

        const toggleText = reloadEnabled ? 'Disable Reload' : 'Enable Reload';
        const reloadButton = canReload
            ? `<button class="btn-reload" onclick="reloadJob('${job.id}')">Reload</button>`
            : '';

        const removeButton = !isDaemon
            ? `<button class="btn-remove" onclick="removeJob('${job.id}')" title="Remove">×</button>`
            : '';

        return `<div class="job-card${daemonClass}">` +
            `<div class="job-header">` +
            `<div class="job-name${daemonNameClass}">${escapeHtml(job.name)}</div>` +
            `<div class="job-header-right">` +
            `<span class="status-badge ${getStatusClass(job.status)}">${formatStatus(job.status)}</span>` +
            removeButton +
            `</div>` +
            `</div>` +
            `<div class="job-details">` +
            `<div class="job-info"><strong>ID:</strong> ${escapeHtml(job.id)}</div>` +
            pidHtml + portsHtml + uptimeHtml + reloadStatusHtml +
            `</div>` +
            errorHtml +
            `<div class="job-actions">` +
            `<button class="btn-logs" onclick="showLogs('${job.id}', '${escapeHtml(job.name)}')">Logs</button>` +
            reloadButton +
            `<button class="btn-stop" onclick="stopJob('${job.id}', ${isDaemon})">Stop</button>` +
            (canReload ? `<button class="btn-toggle ${!reloadEnabled ? 'disabled' : ''}" onclick="toggleReload('${job.id}')">${toggleText}</button>` : '') +
            `</div>` +
            `</div>`;
    }).join('');
}

function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
}

async function loadJobs() {
    try {
        const response = await fetch('/api/jobs');
        if (!response.ok) throw new Error('Failed to load jobs');
        const jobs = await response.json();
        renderJobs(jobs);
    } catch (error) {
        document.getElementById('jobs-container').innerHTML =
            '<div class="empty-state">Error loading jobs: ' + escapeHtml(error.message) + '</div>';
    }
}

async function reloadJob(id) {
    if (id === 'daemon') {
        alert('Cannot reload the daemon');
        return;
    }
    try {
        const response = await fetch('/api/jobs/reload?id=' + id, { method: 'POST' });
        if (!response.ok) {
            const errorText = await response.text();
            throw new Error(errorText || 'Failed to reload job');
        }
        setTimeout(loadJobs, 500);
    } catch (error) {
        alert('Error: ' + error.message);
    }
}

async function stopJob(id, isDaemon) {
    let message;
    if (isDaemon) {
        message = '⚠️ WARNING: You are about to stop the Gold Daemon!\n\n' +
            'This will:\n' +
            '• Shut down the dashboard\n' +
            '• Stop all running processes\n' +
            '• Disconnect all active sessions\n\n' +
            'Are you absolutely sure you want to continue?';
    } else {
        message = 'Are you sure you want to stop this job?';
    }

    if (!confirm(message)) return;

    try {
        const response = await fetch('/api/jobs/stop?id=' + id, { method: 'POST' });
        if (!response.ok) {
            const errorText = await response.text();
            throw new Error(errorText || 'Failed to stop job');
        }
        if (isDaemon) {
            setTimeout(() => {
                document.body.innerHTML = '<div style="text-align: center; padding: 2rem; font-family: system-ui;"><h1>Daemon Stopped</h1><p>The Gold daemon has been shut down.</p></div>';
            }, 1000);
        } else {
            setTimeout(loadJobs, 500);
        }
    } catch (error) {
        alert('Error: ' + error.message);
    }
}

async function removeJob(id) {
    if (id === 'daemon') {
        alert('Cannot remove the daemon');
        return;
    }
    if (!confirm('Are you sure you want to remove this job from the dashboard?')) return;

    try {
        const response = await fetch('/api/jobs/remove?id=' + id, { method: 'POST' });
        if (!response.ok) {
            const errorText = await response.text();
            throw new Error(errorText || 'Failed to remove job');
        }
        setTimeout(loadJobs, 500);
    } catch (error) {
        alert('Error: ' + error.message);
    }
}

async function toggleReload(id) {
    if (id === 'daemon') {
        alert('Cannot toggle reload for the daemon');
        return;
    }
    try {
        const response = await fetch('/api/jobs/toggle?id=' + id, { method: 'POST' });
        if (!response.ok) {
            const errorText = await response.text();
            throw new Error(errorText || 'Failed to toggle reload');
        }
        setTimeout(loadJobs, 500);
    } catch (error) {
        alert('Error: ' + error.message);
    }
}

function showLogs(id, name) {
    if (currentLogEventSource) {
        currentLogEventSource.close();
    }

    const modal = document.getElementById('logs-modal');
    const modalTitle = document.getElementById('logs-modal-title');
    const logsContent = document.getElementById('logs-content');

    modalTitle.textContent = `Logs: ${name}`;
    logsContent.innerHTML = '<div class="logs-placeholder">Connecting to logs stream...</div>';
    modal.style.display = 'flex';

    const eventSource = new EventSource(`/api/jobs/logs?id=${encodeURIComponent(id)}`);
    currentLogEventSource = eventSource;

    eventSource.onmessage = function (event) {
        const placeholder = logsContent.querySelector('.logs-placeholder');
        if (placeholder) {
            logsContent.removeChild(placeholder);
        }
        if (event.data.trim() === '') {
            return;
        }
        const logLine = document.createElement('div');
        logLine.className = 'log-line';
        logLine.textContent = event.data;
        logsContent.appendChild(logLine);
        logsContent.scrollTop = logsContent.scrollHeight;
    };

    eventSource.onerror = function () {
        if (logsContent.querySelector('.logs-placeholder')) {
            logsContent.innerHTML = '<div class="logs-placeholder">Error: Could not connect to logs stream.</div>';
        }
    };
}

function closeLogsModal() {
    if (currentLogEventSource) {
        currentLogEventSource.close();
        currentLogEventSource = null;
    }
    document.getElementById('logs-modal').style.display = 'none';
}

document.addEventListener('DOMContentLoaded', function () {
    const modal = document.getElementById('logs-modal');
    modal.addEventListener('click', function (e) {
        if (e.target === modal) {
            closeLogsModal();
        }
    });

    const closeBtn = document.getElementById('logs-modal-close');
    closeBtn.addEventListener('click', closeLogsModal);
});

loadJobs();
setInterval(loadJobs, 2000);