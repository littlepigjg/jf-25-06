const { EventEmitter } = require('events');
const http = require('http');
const https = require('https');
const { URL } = require('url');

class RemoteSyncManager extends EventEmitter {
  constructor(options = {}) {
    super();
    this.serverUrl = options.serverUrl || '';
    this.authToken = options.authToken || '';
    this.sendInterval = options.sendInterval || 60000;
    this.maxRetryCount = options.maxRetryCount || 3;
    this.maxCacheSize = options.maxCacheSize || 1000;
    
    this.cacheQueue = [];
    this.currentRetryCount = 0;
    this.isSending = false;
    this.isPaused = false;
    this.sendTimer = null;
    this.isRunning = false;
    this.connectionStatus = 'disconnected';
    this.lastSendTime = null;
    this.totalSent = 0;
    this.totalFailed = 0;
  }

  updateConfig(options = {}) {
    if (options.serverUrl !== undefined) {
      this.serverUrl = options.serverUrl;
    }
    if (options.authToken !== undefined) {
      this.authToken = options.authToken;
    }
    if (options.sendInterval !== undefined) {
      this.sendInterval = options.sendInterval;
      if (this.isRunning && this.sendTimer) {
        this.stopTimer();
        this.startTimer();
      }
    }
    if (options.maxCacheSize !== undefined) {
      this.maxCacheSize = options.maxCacheSize;
      this.trimCache();
    }
    this.emit('config-updated', this.getStatus());
  }

  start() {
    if (this.isRunning) return;
    if (!this.serverUrl) {
      this.emit('error', new Error('服务器URL未配置'));
      return false;
    }
    this.isRunning = true;
    this.isPaused = false;
    this.currentRetryCount = 0;
    this.startTimer();
    this.updateConnectionStatus('connected');
    this.emit('started', this.getStatus());
    return true;
  }

  stop() {
    if (!this.isRunning) return;
    this.isRunning = false;
    this.stopTimer();
    this.updateConnectionStatus('disconnected');
    this.emit('stopped', this.getStatus());
  }

  pause() {
    if (!this.isRunning || this.isPaused) return;
    this.isPaused = true;
    this.stopTimer();
    this.updateConnectionStatus('paused');
    this.emit('paused', this.getStatus());
  }

  resume() {
    if (!this.isRunning || !this.isPaused) return;
    this.isPaused = false;
    this.currentRetryCount = 0;
    this.startTimer();
    this.updateConnectionStatus('connected');
    this.emit('resumed', this.getStatus());
    this.flushCache();
  }

  addData(data) {
    if (!this.isRunning) return;
    
    const record = {
      timestamp: new Date().toISOString(),
      data: data
    };
    
    this.cacheQueue.push(record);
    this.trimCache();
    this.emit('data-added', { cacheSize: this.cacheQueue.length });
  }

  async sendData(data) {
    if (!this.serverUrl) {
      throw new Error('服务器URL未配置');
    }

    return new Promise((resolve, reject) => {
      try {
        const url = new URL(this.serverUrl);
        const isHttps = url.protocol === 'https:';
        const client = isHttps ? https : http;

        const postData = JSON.stringify(data);

        const options = {
          hostname: url.hostname,
          port: url.port || (isHttps ? 443 : 80),
          path: url.pathname + url.search,
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(postData)
          }
        };

        if (this.authToken) {
          options.headers['Authorization'] = `Bearer ${this.authToken}`;
        }

        const req = client.request(options, (res) => {
          let body = '';
          res.on('data', (chunk) => {
            body += chunk;
          });
          res.on('end', () => {
            if (res.statusCode >= 200 && res.statusCode < 300) {
              resolve({ statusCode: res.statusCode, body });
            } else {
              reject(new Error(`HTTP ${res.statusCode}: ${body}`));
            }
          });
        });

        req.on('error', (err) => {
          reject(err);
        });

        req.setTimeout(10000, () => {
          req.destroy(new Error('请求超时'));
        });

        req.write(postData);
        req.end();
      } catch (err) {
        reject(err);
      }
    });
  }

  async flushCache() {
    if (this.isSending || this.cacheQueue.length === 0 || this.isPaused) return;
    
    this.isSending = true;
    
    try {
      const batchSize = Math.min(10, this.cacheQueue.length);
      const batch = this.cacheQueue.slice(0, batchSize);
      
      const payload = {
        records: batch.map(item => item.data),
        timestamps: batch.map(item => item.timestamp),
        batchSize: batch.length,
        sentAt: new Date().toISOString()
      };
      
      await this.sendData(payload);
      
      this.cacheQueue.splice(0, batchSize);
      this.currentRetryCount = 0;
      this.totalSent += batch.length;
      this.lastSendTime = new Date();
      this.updateConnectionStatus('connected');
      
      this.emit('send-success', {
        count: batch.length,
        cacheSize: this.cacheQueue.length,
        totalSent: this.totalSent
      });
      
      if (this.cacheQueue.length > 0) {
        setTimeout(() => this.flushCache(), 500);
      }
    } catch (err) {
      this.currentRetryCount++;
      this.totalFailed++;
      
      this.emit('send-error', {
        error: err.message,
        retryCount: this.currentRetryCount,
        maxRetry: this.maxRetryCount,
        cacheSize: this.cacheQueue.length
      });
      
      if (this.currentRetryCount >= this.maxRetryCount) {
        this.pause();
        this.emit('max-retries-reached', {
          error: err.message,
          cacheSize: this.cacheQueue.length
        });
      }
    } finally {
      this.isSending = false;
    }
  }

  startTimer() {
    if (this.sendTimer) return;
    this.sendTimer = setInterval(() => {
      this.flushCache();
    }, this.sendInterval);
  }

  stopTimer() {
    if (this.sendTimer) {
      clearInterval(this.sendTimer);
      this.sendTimer = null;
    }
  }

  trimCache() {
    if (this.cacheQueue.length > this.maxCacheSize) {
      const excess = this.cacheQueue.length - this.maxCacheSize;
      this.cacheQueue.splice(0, excess);
      this.emit('cache-trimmed', { removed: excess, cacheSize: this.cacheQueue.length });
    }
  }

  updateConnectionStatus(status) {
    this.connectionStatus = status;
    this.emit('status-changed', this.getStatus());
  }

  getStatus() {
    return {
      isRunning: this.isRunning,
      isPaused: this.isPaused,
      connectionStatus: this.connectionStatus,
      serverUrl: this.serverUrl,
      sendInterval: this.sendInterval,
      cacheSize: this.cacheQueue.length,
      maxCacheSize: this.maxCacheSize,
      currentRetryCount: this.currentRetryCount,
      maxRetryCount: this.maxRetryCount,
      lastSendTime: this.lastSendTime ? this.lastSendTime.toISOString() : null,
      totalSent: this.totalSent,
      totalFailed: this.totalFailed,
      hasAuthToken: !!this.authToken
    };
  }

  clearCache() {
    const count = this.cacheQueue.length;
    this.cacheQueue = [];
    this.emit('cache-cleared', { count });
    return count;
  }

  testConnection() {
    return new Promise(async (resolve) => {
      if (!this.serverUrl) {
        resolve({ success: false, error: '服务器URL未配置' });
        return;
      }

      try {
        const testPayload = {
          type: 'test',
          timestamp: new Date().toISOString(),
          message: '连接测试'
        };
        await this.sendData(testPayload);
        resolve({ success: true });
      } catch (err) {
        resolve({ success: false, error: err.message });
      }
    });
  }
}

module.exports = RemoteSyncManager;
