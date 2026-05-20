const express = require('express');
const multer = require('multer');
const cors = require('cors');
const bodyParser = require('body-parser');
const path = require('path');
const fs = require('fs');
const lockfile = require('proper-lockfile');

const app = express();
const PORT = process.env.PORT || 3000;

const LOCK_STRATEGY = process.env.LOCK_STRATEGY || 'optimistic';

app.use(cors());
app.use(bodyParser.json());
app.use(bodyParser.urlencoded({ extended: true }));

const UPLOADS_DIR = path.join(__dirname, 'uploads');
const DATA_DIR = path.join(__dirname, 'data');
const MYGAME_DIR = path.join(__dirname, 'mygame');

[UPLOADS_DIR, DATA_DIR, MYGAME_DIR].forEach(dir => {
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
});

class OptimisticJsonStore {
  constructor(filePath, defaultValue = null, options = {}) {
    this.filePath = filePath;
    this.defaultValue = defaultValue;
    this.maxRetries = options.maxRetries || 5;
    this.retryDelay = options.retryDelay || 50;
    this.maxRetryDelay = options.maxRetryDelay || 500;
    
    this._ensureFileExists();
  }

  _ensureFileExists() {
    if (!fs.existsSync(this.filePath)) {
      const dir = path.dirname(this.filePath);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }
      const initialData = {
        _version: 1,
        _lastModified: Date.now(),
        data: this.defaultValue
      };
      fs.writeFileSync(this.filePath, JSON.stringify(initialData, null, 2), 'utf8');
    }
  }

  _readWithVersion() {
    try {
      const raw = fs.readFileSync(this.filePath, 'utf8');
      const wrapper = JSON.parse(raw);
      return {
        version: wrapper._version || 0,
        lastModified: wrapper._lastModified || 0,
        data: wrapper.data !== undefined ? wrapper.data : wrapper
      };
    } catch (e) {
      console.error(`[OptimisticJsonStore] 读取失败 ${this.filePath}:`, e.message);
      return { version: 0, lastModified: 0, data: this.defaultValue };
    }
  }

  _atomicWriteWithVersion(data, expectedVersion) {
    const current = this._readWithVersion();
    
    if (current.version !== expectedVersion) {
      return { success: false, conflict: true, currentVersion: current.version };
    }
    
    const newVersion = current.version + 1;
    const wrapper = {
      _version: newVersion,
      _lastModified: Date.now(),
      data: data
    };
    
    const tempPath = this.filePath + '.tmp.' + process.pid + '.' + Date.now();
    fs.writeFileSync(tempPath, JSON.stringify(wrapper, null, 2), 'utf8');
    fs.renameSync(tempPath, this.filePath);
    
    return { success: true, newVersion };
  }

  get() {
    const { data } = this._readWithVersion();
    return data;
  }

  async set(data) {
    return this.update(() => data);
  }

  async update(updater) {
    let retries = 0;
    
    while (retries < this.maxRetries) {
      const { version, data: currentData } = this._readWithVersion();
      
      const updatedData = updater(currentData);
      
      const result = this._atomicWriteWithVersion(updatedData, version);
      
      if (result.success) {
        return updatedData;
      }
      
      retries++;
      
      if (retries >= this.maxRetries) {
        console.warn(`[OptimisticJsonStore] 乐观锁冲突，已重试 ${retries} 次 ${this.filePath}`);
        throw new Error('系统繁忙，数据更新失败，请重试');
      }
      
      const delay = Math.min(
        this.retryDelay * Math.pow(2, retries - 1),
        this.maxRetryDelay
      );
      
      console.debug(`[OptimisticJsonStore] 版本冲突，重试 ${retries}/${this.maxRetries}，延迟 ${delay}ms`);
      await new Promise(r => setTimeout(r, delay + Math.random() * 50));
    }
    
    throw new Error('更新失败');
  }

  async transaction(transactionFn) {
    return this.update(current => {
      let result;
      transactionFn(current, (newData) => {
        result = newData;
      });
      return result !== undefined ? result : current;
    });
  }
}

class PessimisticJsonStore {
  constructor(filePath, defaultValue = null, options = {}) {
    this.filePath = filePath;
    this.defaultValue = defaultValue;
    this.lockTimeout = options.lockTimeout || 5000;
    this.lockRetry = options.lockRetry || 3;
    this.lockRetryDelay = options.lockRetryDelay || 100;
    
    this._ensureFileExists();
  }

  _ensureFileExists() {
    if (!fs.existsSync(this.filePath)) {
      const dir = path.dirname(this.filePath);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }
      fs.writeFileSync(this.filePath, JSON.stringify(this.defaultValue, null, 2), 'utf8');
    }
  }

  _readFileSync() {
    try {
      const data = fs.readFileSync(this.filePath, 'utf8');
      return JSON.parse(data);
    } catch (e) {
      console.error(`[PessimisticJsonStore] 读取失败 ${this.filePath}:`, e.message);
      return this.defaultValue;
    }
  }

  _atomicWriteSync(data) {
    const tempPath = this.filePath + '.tmp.' + process.pid + '.' + Date.now();
    fs.writeFileSync(tempPath, JSON.stringify(data, null, 2), 'utf8');
    fs.renameSync(tempPath, this.filePath);
  }

  async _withLock(operation) {
    let release = null;
    
    try {
      release = await lockfile.lock(this.filePath, {
        stale: this.lockTimeout,
        retries: {
          retries: this.lockRetry,
          minTimeout: this.lockRetryDelay,
          maxTimeout: this.lockRetryDelay * 5,
          factor: 2
        }
      });
      
      return await operation();
      
    } catch (e) {
      if (e.code === 'ELOCKED' || e.message.includes('locked') || e.message.includes('Lock')) {
        console.warn(`[PessimisticJsonStore] 锁竞争 ${this.filePath}: ${e.message}`);
        throw new Error(`系统繁忙，请稍后重试 (锁竞争)`);
      }
      console.error(`[PessimisticJsonStore] 操作失败 ${this.filePath}:`, e.message);
      throw e;
    } finally {
      if (release) {
        try {
          await release();
        } catch (e) {
          console.warn(`[PessimisticJsonStore] 释放锁警告 ${this.filePath}:`, e.message);
        }
      }
    }
  }

  get() {
    return this._readFileSync();
  }

  async set(data) {
    return this._withLock(async () => {
      this._atomicWriteSync(data);
      return data;
    });
  }

  async update(updater) {
    return this._withLock(async () => {
      const current = this._readFileSync();
      const updated = updater(current);
      this._atomicWriteSync(updated);
      return updated;
    });
  }

  async transaction(transactionFn) {
    return this._withLock(async () => {
      const current = this._readFileSync();
      let result;
      await transactionFn(current, (newData) => {
        this._atomicWriteSync(newData);
        result = newData;
      });
      return result !== undefined ? result : current;
    });
  }
}

const JsonStore = LOCK_STRATEGY === 'pessimistic' ? PessimisticJsonStore : OptimisticJsonStore;

const HISTORY_FILE = path.join(DATA_DIR, 'history.json');
const CONFIG_FILE = path.join(__dirname, 'config.json');
const BEST_FILE = path.join(DATA_DIR, 'bests.json');

const defaultConfig = {
  gameModes: {
    classic: { label: '经典', duration: 25000, goldenChance: 0.08, bombChance: 0.06 },
    blitz: { label: '闪电', duration: 15000, goldenChance: 0.12, bombChance: 0.1 },
    zen: { label: '禅', duration: 60000, goldenChance: 0.1, bombChance: 0.03 }
  },
  icons: { normal: 'mygame/normal.jpg.png', hit: 'mygame/hit.jpg.png' },
  backgroundMusic: { enabled: true, type: 'generated', file: null, preset: 'ymca', volume: 0.8 },
  difficulty: { minShowTime: 350, maxShowTime: 850, extraMoleStart: 0.5, triMoleStart: 0.8 }
};

const storeOptions = {
  maxRetries: 5,
  retryDelay: 50,
  maxRetryDelay: 500
};

const historyStore = new JsonStore(HISTORY_FILE, [], storeOptions);
const configStore = new JsonStore(CONFIG_FILE, defaultConfig, storeOptions);
const bestsStore = new JsonStore(BEST_FILE, {}, storeOptions);

const storage = multer.diskStorage({
  destination: (req, file, cb) => {
    cb(null, UPLOADS_DIR);
  },
  filename: (req, file, cb) => {
    const timestamp = Date.now();
    const ext = path.extname(file.originalname);
    const type = req.params.type || 'file';
    cb(null, `${type}_${timestamp}${ext}`);
  }
});

const upload = multer({
  storage: storage,
  limits: { fileSize: 5 * 1024 * 1024 },
  fileFilter: (req, file, cb) => {
    const allowedTypes = ['image/jpeg', 'image/png', 'image/gif', 'image/webp', 'audio/mpeg', 'audio/mp3', 'audio/wav', 'audio/ogg'];
    if (allowedTypes.includes(file.mimetype) || 
        file.mimetype.startsWith('image/') || 
        file.mimetype.startsWith('audio/')) {
      cb(null, true);
    } else {
      cb(new Error('不支持的文件类型'));
    }
  }
});

app.use(express.static(__dirname));
app.use('/uploads', express.static(UPLOADS_DIR));
app.use('/mygame', express.static(MYGAME_DIR));

app.get('/api/health', (req, res) => {
  res.json({ 
    status: 'ok', 
    timestamp: Date.now(),
    pid: process.pid,
    lockStrategy: LOCK_STRATEGY,
    storeClass: JsonStore.name
  });
});

app.get('/api/config', (req, res) => {
  const config = configStore.get();
  res.json(config);
});

app.put('/api/config', async (req, res) => {
  try {
    const newConfig = await configStore.update(current => ({
      ...current,
      ...req.body
    }));
    res.json(newConfig);
  } catch (e) {
    res.status(500).json({ error: '配置更新失败', message: e.message });
  }
});

app.put('/api/config/mode/:mode', async (req, res) => {
  const mode = req.params.mode;
  try {
    const config = await configStore.update(current => {
      if (!current.gameModes[mode]) {
        throw new Error('模式不存在');
      }
      current.gameModes[mode] = { ...current.gameModes[mode], ...req.body };
      return current;
    });
    res.json(config);
  } catch (e) {
    if (e.message === '模式不存在') {
      res.status(404).json({ error: e.message });
    } else {
      res.status(500).json({ error: '配置更新失败', message: e.message });
    }
  }
});

app.post('/api/upload/icon/:type', upload.single('icon'), async (req, res) => {
  const type = req.params.type;
  if (!req.file) {
    return res.status(400).json({ error: '没有上传文件' });
  }
  
  try {
    const config = await configStore.update(current => {
      const oldPath = current.icons[type];
      
      if (oldPath && oldPath.startsWith('/uploads/')) {
        const oldFullPath = path.join(__dirname, oldPath);
        if (fs.existsSync(oldFullPath)) {
          fs.unlinkSync(oldFullPath);
        }
      }
      
      current.icons[type] = `/uploads/${req.file.filename}`;
      return current;
    });
    
    res.json({
      success: true,
      type: type,
      path: config.icons[type],
      filename: req.file.filename
    });
  } catch (e) {
    res.status(500).json({ error: '上传失败', message: e.message });
  }
});

app.post('/api/upload/music', upload.single('music'), async (req, res) => {
  if (!req.file) {
    return res.status(400).json({ error: '没有上传文件' });
  }
  
  try {
    const config = await configStore.update(current => {
      const oldPath = current.backgroundMusic.file;
      
      if (oldPath && oldPath.startsWith('/uploads/')) {
        const oldFullPath = path.join(__dirname, oldPath);
        if (fs.existsSync(oldFullPath)) {
          fs.unlinkSync(oldFullPath);
        }
      }
      
      current.backgroundMusic.type = 'file';
      current.backgroundMusic.file = `/uploads/${req.file.filename}`;
      current.backgroundMusic.enabled = true;
      return current;
    });
    
    res.json({
      success: true,
      type: 'file',
      path: config.backgroundMusic.file,
      filename: req.file.filename
    });
  } catch (e) {
    res.status(500).json({ error: '上传失败', message: e.message });
  }
});

app.put('/api/music/preset/:preset', async (req, res) => {
  const preset = req.params.preset;
  try {
    const config = await configStore.update(current => {
      current.backgroundMusic.type = 'generated';
      current.backgroundMusic.preset = preset;
      current.backgroundMusic.file = null;
      return current;
    });
    
    res.json({
      success: true,
      type: 'generated',
      preset: preset
    });
  } catch (e) {
    res.status(500).json({ error: '更新失败', message: e.message });
  }
});

app.get('/api/history', (req, res) => {
  const history = historyStore.get();
  res.json(history);
});

app.post('/api/history', async (req, res) => {
  const entry = req.body;
  
  try {
    const updated = await historyStore.update(current => {
      entry.date = new Date().toLocaleString('zh-CN');
      const newHistory = [entry, ...current];
      if (newHistory.length > 100) {
        newHistory.length = 100;
      }
      return newHistory;
    });
    
    res.json({ success: true, entry: updated[0] });
  } catch (e) {
    res.status(500).json({ error: '保存失败', message: e.message });
  }
});

app.delete('/api/history', async (req, res) => {
  try {
    await historyStore.set([]);
    res.json({ success: true, message: '历史记录已清除' });
  } catch (e) {
    res.status(500).json({ error: '清除失败', message: e.message });
  }
});

app.get('/api/best/:mode', (req, res) => {
  const mode = req.params.mode;
  const bests = bestsStore.get();
  res.json({ mode: mode, best: bests[mode] || 0 });
});

app.put('/api/best/:mode', async (req, res) => {
  const mode = req.params.mode;
  const score = req.body.score;
  
  try {
    let result;
    await bestsStore.transaction((current, save) => {
      const currentBest = current[mode] || 0;
      
      if (!current[mode] || score > current[mode]) {
        current[mode] = score;
        save(current);
        result = { success: true, mode: mode, best: score, isNewRecord: true };
      } else {
        result = { success: true, mode: mode, best: currentBest, isNewRecord: false };
      }
    });
    
    res.json(result);
  } catch (e) {
    res.status(500).json({ error: '保存失败', message: e.message });
  }
});

app.get('/api/lock-test', async (req, res) => {
  const testId = Date.now() + '_' + Math.random().toString(36).substr(2, 6);
  const count = parseInt(req.query.count) || 10;
  const delay = parseInt(req.query.delay) || 10;
  
  const results = [];
  
  for (let i = 0; i < count; i++) {
    try {
      await historyStore.update(current => {
        const testEntry = {
          testId,
          pid: process.pid,
          iteration: i + 1,
          timestamp: Date.now(),
          strategy: LOCK_STRATEGY
        };
        return [testEntry, ...current];
      });
      results.push({ success: true, iteration: i + 1 });
    } catch (e) {
      results.push({ success: false, iteration: i + 1, error: e.message });
    }
    
    if (delay > 0 && i < count - 1) {
      await new Promise(r => setTimeout(r, delay));
    }
  }
  
  const successCount = results.filter(r => r.success).length;
  const failCount = results.filter(r => !r.success).length;
  
  res.json({
    testId,
    pid: process.pid,
    strategy: LOCK_STRATEGY,
    total: count,
    success: successCount,
    failed: failCount,
    results
  });
});

app.get('/admin', (req, res) => {
  const config = configStore.get();
  const history = historyStore.get();
  const bests = bestsStore.get();
  
  const strategyInfo = LOCK_STRATEGY === 'pessimistic' 
    ? {
        name: '悲观锁 (Pessimistic Locking)',
        desc: '使用 proper-lockfile 获取 OS 级文件锁',
        suitable: '✅ 适合：单机部署、低并发场景',
        warning: '⚠️ 多容器 NFS 共享卷可能有性能问题',
        color: '#f39c12'
      }
    : {
        name: '乐观锁 (Optimistic Locking)',
        desc: '使用版本号 + 原子 rename，冲突时指数退避重试',
        suitable: '✅ 适合：多容器部署、高并发场景、网络共享卷',
        warning: '无锁竞争，性能更好',
        color: '#2ecc71'
      };
  
  const html = `
<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>压力消消乐 - 后台管理</title>
  <style>
    * { margin: 0; padding: 0; box-sizing: border-box; }
    body { font-family: 'PingFang SC', 'Microsoft YaHei', sans-serif; background: #1a1a2e; color: #eee; padding: 20px; }
    .container { max-width: 1200px; margin: 0 auto; }
    h1 { margin-bottom: 20px; color: #f1c40f; }
    .section { background: #16213e; border-radius: 12px; padding: 20px; margin-bottom: 20px; }
    .section h2 { margin-bottom: 15px; color: #3498db; font-size: 18px; }
    .form-group { margin-bottom: 15px; }
    .form-group label { display: block; margin-bottom: 5px; color: #aaa; font-size: 13px; }
    .form-group input, .form-group select { 
      width: 100%; padding: 10px; background: #1e2d45; border: 1px solid #333; 
      border-radius: 6px; color: #eee; font-size: 14px; 
    }
    .form-group input:focus, .form-group select:focus { outline: none; border-color: #f1c40f; }
    .btn { padding: 10px 24px; border: none; border-radius: 6px; cursor: pointer; font-size: 14px; font-weight: 600; }
    .btn-primary { background: #e74c3c; color: white; }
    .btn-success { background: #2ecc71; color: white; }
    .btn-secondary { background: #3498db; color: white; }
    .btn-warning { background: #f39c12; color: white; }
    .btn:hover { opacity: 0.9; }
    .grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 15px; }
    .grid-2 { display: grid; grid-template-columns: repeat(2, 1fr); gap: 15px; }
    .mode-card { background: #1e2d45; border-radius: 8px; padding: 15px; }
    .mode-card h3 { margin-bottom: 10px; color: #f1c40f; }
    .icon-preview { display: flex; gap: 20px; align-items: center; margin-top: 10px; }
    .icon-box { width: 80px; height: 80px; border-radius: 50%; background: #1e2d45; display: flex; align-items: center; justify-content: center; overflow: hidden; border: 2px solid #333; }
    .icon-box img { width: 100%; height: 100%; object-fit: cover; }
    .upload-area { margin-top: 15px; }
    .history-item { display: flex; justify-content: space-between; padding: 10px; border-bottom: 1px solid #1e2d45; font-size: 14px; }
    .history-item:last-child { border-bottom: none; }
    .h-score { color: #f1c40f; font-weight: 700; }
    .status { margin-top: 10px; padding: 10px; border-radius: 6px; display: none; }
    .status.success { background: rgba(46, 204, 113, 0.2); color: #2ecc71; display: block; }
    .status.error { background: rgba(231, 76, 60, 0.2); color: #e74c3c; display: block; }
    .tabs { display: flex; gap: 10px; margin-bottom: 20px; flex-wrap: wrap; }
    .tab { padding: 10px 20px; background: #1e2d45; border-radius: 6px; cursor: pointer; border: none; color: #aaa; font-size: 14px; }
    .tab.active { background: #f1c40f; color: #000; }
    .tab-content { display: none; }
    .tab-content.active { display: block; }
    .music-option { display: flex; align-items: center; gap: 15px; padding: 12px; background: #1e2d45; border-radius: 8px; margin-bottom: 10px; cursor: pointer; border: 2px solid transparent; }
    .music-option:hover { border-color: #555; }
    .music-option.active { border-color: #f1c40f; }
    .music-option .radio { width: 18px; height: 18px; border-radius: 50%; border: 2px solid #555; display: flex; align-items: center; justify-content: center; }
    .music-option.active .radio { border-color: #f1c40f; }
    .music-option.active .radio::after { content: ''; width: 10px; height: 10px; border-radius: 50%; background: #f1c40f; }
    .music-info { flex: 1; }
    .music-info h4 { font-size: 14px; margin-bottom: 3px; }
    .music-info p { font-size: 12px; color: #666; }
    .lock-info { background: #1e2d45; padding: 15px; border-radius: 8px; margin-bottom: 15px; font-size: 13px; }
    .lock-info .ok { color: #2ecc71; }
    .lock-info .warn { color: #f39c12; }
    .lock-info code { background: #0d1b2a; padding: 2px 6px; border-radius: 4px; font-family: monospace; }
    .strategy-badge { display: inline-block; padding: 4px 12px; border-radius: 4px; font-weight: 600; margin-bottom: 8px; }
    .multi-process-test { display: flex; gap: 10px; flex-wrap: wrap; margin-top: 10px; }
    .comparison-table { width: 100%; border-collapse: collapse; font-size: 13px; margin-top: 15px; }
    .comparison-table th, .comparison-table td { padding: 10px; border: 1px solid #333; text-align: left; }
    .comparison-table th { background: #1e2d45; color: #f1c40f; }
    .comparison-table td { background: #0d1b2a; }
    .check { color: #2ecc71; }
    .cross { color: #e74c3c; }
    .highlight { background: rgba(46, 204, 113, 0.1) !important; }
  </style>
</head>
<body>
  <div class="container">
    <h1>🎮 压力消消乐 - 后台管理</h1>
    
    <div class="lock-info">
      <span class="strategy-badge" style="background: ${strategyInfo.color}; color: #000;">当前策略: ${strategyInfo.name}</span><br>
      <strong>📋 策略说明</strong>: ${strategyInfo.desc}<br>
      <span class="ok">${strategyInfo.suitable}</span><br>
      <span class="warn">${strategyInfo.warning}</span><br>
      当前进程 PID: <code>${process.pid}</code>
    </div>
    
    <div class="tabs">
      <button class="tab active" data-tab="modes">游戏模式</button>
      <button class="tab" data-tab="icons">图标设置</button>
      <button class="tab" data-tab="music">背景音乐</button>
      <button class="tab" data-tab="history">历史记录</button>
      <button class="tab" data-tab="architecture">架构说明</button>
      <button class="tab" data-tab="test">并发测试</button>
    </div>

    <div id="tab-modes" class="tab-content active">
      <div class="section">
        <h2>🎯 游戏模式配置</h2>
        <div class="grid-3" id="modes-container">
          ${Object.entries(config.gameModes).map(([key, mode]) => `
            <div class="mode-card" data-mode="${key}">
              <h3>${mode.label}模式</h3>
              <div class="form-group">
                <label>时长 (毫秒)</label>
                <input type="number" class="mode-duration" data-mode="${key}" value="${mode.duration}">
              </div>
              <div class="form-group">
                <label>金色地鼠概率 (0-1)</label>
                <input type="number" step="0.01" min="0" max="1" class="mode-golden" data-mode="${key}" value="${mode.goldenChance}">
              </div>
              <div class="form-group">
                <label>炸弹地鼠概率 (0-1)</label>
                <input type="number" step="0.01" min="0" max="1" class="mode-bomb" data-mode="${key}" value="${mode.bombChance}">
              </div>
            </div>
          `).join('')}
        </div>
        <div style="margin-top: 15px;">
          <button class="btn btn-success" onclick="saveModes()">💾 保存模式配置</button>
        </div>
        <div id="mode-status" class="status"></div>
      </div>
      
      <div class="section">
        <h2>⚙️ 难度参数</h2>
        <div class="grid-2">
          <div class="form-group">
            <label>地鼠最短显示时间 (毫秒)</label>
            <input type="number" id="diff-minShow" value="${config.difficulty.minShowTime}">
          </div>
          <div class="form-group">
            <label>地鼠最长显示时间 (毫秒)</label>
            <input type="number" id="diff-maxShow" value="${config.difficulty.maxShowTime}">
          </div>
          <div class="form-group">
            <label>多地鼠开始时间 (游戏进度比例)</label>
            <input type="number" step="0.1" min="0" max="1" id="diff-extra" value="${config.difficulty.extraMoleStart}">
          </div>
          <div class="form-group">
            <label>三地鼠开始时间 (游戏进度比例)</label>
            <input type="number" step="0.1" min="0" max="1" id="diff-tri" value="${config.difficulty.triMoleStart}">
          </div>
        </div>
        <div style="margin-top: 15px;">
          <button class="btn btn-success" onclick="saveDifficulty()">💾 保存难度配置</button>
        </div>
        <div id="diff-status" class="status"></div>
      </div>
    </div>

    <div id="tab-icons" class="tab-content">
      <div class="section">
        <h2>🖼 图标设置</h2>
        <div class="grid-2">
          <div>
            <h3 style="margin-bottom: 10px; color: #aaa;">地鼠图标 (正常状态)</h3>
            <div class="icon-preview">
              <div class="icon-box"><img id="preview-normal" src="${config.icons.normal}" alt="normal"></div>
              <div>
                <div class="upload-area">
                  <input type="file" id="upload-normal-input" accept="image/*" style="display:none">
                  <button class="btn btn-secondary" onclick="document.getElementById('upload-normal-input').click()">📤 上传新图标</button>
                </div>
              </div>
            </div>
          </div>
          <div>
            <h3 style="margin-bottom: 10px; color: #aaa;">打击图标 (击中状态)</h3>
            <div class="icon-preview">
              <div class="icon-box"><img id="preview-hit" src="${config.icons.hit}" alt="hit"></div>
              <div>
                <div class="upload-area">
                  <input type="file" id="upload-hit-input" accept="image/*" style="display:none">
                  <button class="btn btn-secondary" onclick="document.getElementById('upload-hit-input').click()">📤 上传新图标</button>
                </div>
              </div>
            </div>
          </div>
        </div>
        <div id="icon-status" class="status" style="margin-top: 15px;"></div>
        <div style="margin-top: 15px;">
          <button class="btn btn-warning" onclick="resetIcons()">🔄 恢复默认图标</button>
        </div>
      </div>
    </div>

    <div id="tab-music" class="tab-content">
      <div class="section">
        <h2>🎵 背景音乐设置</h2>
        
        <div class="music-option ${config.backgroundMusic.type === 'generated' ? 'active' : ''}" onclick="selectMusicType('generated')">
          <div class="radio"></div>
          <div class="music-info">
            <h4>🎹 内置旋律 - YMCA</h4>
            <p>使用 Web Audio API 生成的 Village People 经典 YMCA 风格旋律</p>
          </div>
        </div>
        
        <div class="music-option ${config.backgroundMusic.type === 'file' ? 'active' : ''}" onclick="selectMusicType('file')">
          <div class="radio"></div>
          <div class="music-info">
            <h4>🎶 自定义音频文件</h4>
            <p>上传您喜欢的音乐文件 (支持 MP3, WAV, OGG 格式)</p>
          </div>
        </div>
        
        <div id="custom-music-area" style="${config.backgroundMusic.type === 'file' ? '' : 'display:none;'} margin-top: 20px; padding: 15px; background: #1e2d45; border-radius: 8px;">
          <div style="margin-bottom: 10px;">
            ${config.backgroundMusic.file ? `<span style="color: #2ecc71;">✅ 已上传: ${config.backgroundMusic.file}</span>` : '<span style="color: #666;">还没有上传音频文件</span>'}
          </div>
          <input type="file" id="upload-music-input" accept="audio/*" style="display:none">
          <button class="btn btn-secondary" onclick="document.getElementById('upload-music-input').click()">📤 上传音乐</button>
        </div>
        
        <div style="margin-top: 20px;">
          <div class="form-group" style="max-width: 200px;">
            <label>音量</label>
            <input type="range" id="music-volume" min="0" max="1" step="0.1" value="${config.backgroundMusic.volume}">
            <span id="volume-value" style="margin-left: 10px; color: #f1c40f;">${config.backgroundMusic.volume * 100}%</span>
          </div>
        </div>
        
        <div style="margin-top: 15px;">
          <button class="btn btn-success" onclick="saveMusicConfig()">💾 保存音乐设置</button>
        </div>
        <div id="music-status" class="status" style="margin-top: 15px;"></div>
      </div>
    </div>

    <div id="tab-history" class="tab-content">
      <div class="section">
        <h2>📊 游戏历史记录</h2>
        <div style="margin-bottom: 15px; display: flex; justify-content: space-between; align-items: center;">
          <span style="color: #aaa;">共 ${history.length} 条记录</span>
          <button class="btn btn-warning" onclick="clearAllHistory()">🗑 清除所有记录</button>
        </div>
        <div id="history-list" style="max-height: 400px; overflow-y: auto;">
          ${history.length === 0 ? 
            '<div style="color: #666; padding: 20px; text-align: center;">还没有游戏记录</div>' :
            history.map((h, i) => `
              <div class="history-item">
                <div>
                  <span class="h-score">${h.score} 分</span>
                  <span style="margin-left: 10px; color: #666; font-size: 12px;">${h.mode || '经典'}</span>
                </div>
                <div style="color: #666; font-size: 12px;">${h.date}</div>
              </div>
            `).join('')
          }
        </div>
        <div id="history-status" class="status" style="margin-top: 15px;"></div>
      </div>
      
      <div class="section">
        <h2>🏆 最高分记录</h2>
        <div class="grid-3">
          ${Object.entries(config.gameModes).map(([key, mode]) => `
            <div class="mode-card">
              <h3>${mode.label}模式</h3>
              <div style="font-size: 32px; color: #f1c40f; font-weight: 900;">${bests[key] || 0}</div>
              <div style="color: #666; font-size: 12px;">最高分</div>
            </div>
          `).join('')}
        </div>
      </div>
    </div>

    <div id="tab-architecture" class="tab-content">
      <div class="section">
        <h2>🏗 数据存储架构说明</h2>
        
        <div class="lock-info">
          <strong>📌 两种锁策略对比</strong><br>
          根据部署场景选择合适的策略。
        </div>
        
        <table class="comparison-table">
          <thead>
            <tr>
              <th>特性</th>
              <th>乐观锁 (Optimistic)</th>
              <th>悲观锁 (Pessimistic)</th>
            </tr>
          </thead>
          <tbody>
            <tr class="${LOCK_STRATEGY === 'optimistic' ? 'highlight' : ''}">
              <td><strong>实现方式</strong></td>
              <td>版本号 + 原子 rename + 指数退避重试</td>
              <td>proper-lockfile (OS 级别 fcntl/flock)</td>
            </tr>
            <tr class="${LOCK_STRATEGY === 'optimistic' ? 'highlight' : ''}">
              <td><strong>锁竞争时</strong></td>
              <td><span class="check">✅ 检测到版本冲突，自动重试</span></td>
              <td><span class="warn">⚠️ 等待获取锁，可能超时</span></td>
            </tr>
            <tr class="${LOCK_STRATEGY === 'optimistic' ? 'highlight' : ''}">
              <td><strong>单机部署</strong></td>
              <td><span class="check">✅ 支持</span></td>
              <td><span class="check">✅ 支持（推荐）</span></td>
            </tr>
            <tr class="${LOCK_STRATEGY === 'optimistic' ? 'highlight' : ''}">
              <td><strong>多容器 + Docker Volume</strong></td>
              <td><span class="check">✅ 支持（推荐）</span></td>
              <td><span class="check">✅ 支持（同一主机）</span></td>
            </tr>
            <tr class="${LOCK_STRATEGY === 'optimistic' ? 'highlight' : ''}">
              <td><strong>多容器 + NFS 共享卷</strong></td>
              <td><span class="check">✅ 支持（推荐）</span></td>
              <td><span class="cross">❌ 可能有问题（NFS 锁不一致）</span></td>
            </tr>
            <tr class="${LOCK_STRATEGY === 'optimistic' ? 'highlight' : ''}">
              <td><strong>高并发写入</strong></td>
              <td><span class="check">✅ 性能更好（无锁等待）</span></td>
              <td><span class="warn">⚠️ 可能有锁竞争延迟</span></td>
            </tr>
            <tr class="${LOCK_STRATEGY === 'optimistic' ? 'highlight' : ''}">
              <td><strong>环境变量</strong></td>
              <td><code>LOCK_STRATEGY=optimistic</code> (默认)</td>
              <td><code>LOCK_STRATEGY=pessimistic</code></td>
            </tr>
          </tbody>
        </table>
      </div>
      
      <div class="section">
        <h2>🚀 部署建议</h2>
        
        <div class="lock-info">
          <strong>场景 1：单机开发 / 单容器部署</strong><br>
          两种策略都可以，悲观锁可能更直观。<br>
          <code>npm start</code> 或 <code>LOCK_STRATEGY=pessimistic npm start</code>
        </div>
        
        <div class="lock-info">
          <strong>场景 2：多容器 + 共享存储卷（推荐生产环境）</strong><br>
          <span class="ok">✅ 使用默认的乐观锁策略</span><br>
          乐观锁不依赖 OS 文件锁，在网络存储上表现更好。<br>
          冲突时自动指数退避重试（最大 5 次）。<br><br>
          <strong>Docker Compose 示例:</strong><br>
          <code>
version: '3.8'<br>
services:<br>
&nbsp;&nbsp;app1:<br>
&nbsp;&nbsp;&nbsp;&nbsp;build: .<br>
&nbsp;&nbsp;&nbsp;&nbsp;volumes:<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;- shared-data:/app/data<br>
&nbsp;&nbsp;&nbsp;&nbsp;ports:<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;- "3000:3000"<br>
&nbsp;&nbsp;app2:<br>
&nbsp;&nbsp;&nbsp;&nbsp;build: .<br>
&nbsp;&nbsp;&nbsp;&nbsp;volumes:<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;- shared-data:/app/data<br>
&nbsp;&nbsp;&nbsp;&nbsp;ports:<br>
&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;- "3001:3000"<br>
volumes:<br>
&nbsp;&nbsp;shared-data:
          </code>
        </div>
        
        <div class="lock-info">
          <strong>场景 3：高并发 / 大规模生产环境</strong><br>
          建议迁移到真正的数据库：<br>
          • <strong>Redis</strong>: 分布式锁 + 缓存<br>
          • <strong>SQLite</strong>: 单机更好的并发控制<br>
          • <strong>PostgreSQL/MySQL</strong>: 真正的生产级数据库
        </div>
      </div>
      
      <div class="section">
        <h2>📁 数据文件结构</h2>
        <div class="lock-info">
          <code>data/</code><br>
          &nbsp;&nbsp;<code>history.json</code> - 游戏历史记录（乐观锁带版本号）<br>
          &nbsp;&nbsp;<code>bests.json</code> - 各模式最高分（乐观锁带版本号）<br><br>
          <code>config.json</code> - 游戏配置（乐观锁带版本号）<br><br>
          <strong>乐观锁文件格式:</strong><br>
          <code>
{<br>
&nbsp;&nbsp;"_version": 1,<br>
&nbsp;&nbsp;"_lastModified": 1714567890123,<br>
&nbsp;&nbsp;"data": [...]  // 实际数据<br>
}
          </code>
        </div>
      </div>
    </div>

    <div id="tab-test" class="tab-content">
      <div class="section">
        <h2>🧪 并发写入测试</h2>
        <p style="color: #aaa; margin-bottom: 15px;">
          当前使用 <strong>${strategyInfo.name}</strong> 策略。
        </p>
        
        <div style="margin-bottom: 15px;">
          <div class="form-group" style="max-width: 200px; display: inline-block; margin-right: 20px;">
            <label>并发请求数</label>
            <input type="number" id="test-count" value="10" min="1" max="100">
          </div>
        </div>
        
        <div class="multi-process-test">
          <button class="btn btn-primary" onclick="runConcurrencyTest()">🚀 单进程并发测试</button>
          <button class="btn btn-secondary" onclick="runLockTest()">🔍 串行锁测试</button>
          <button class="btn btn-warning" onclick="clearTestHistory()">🗑 清除测试数据</button>
        </div>
        
        <div class="lock-info" style="margin-top: 15px;">
          <strong>💡 多进程对比测试方法:</strong><br>
          1. 在两个终端分别启动:<br>
          &nbsp;&nbsp;<code>PORT=3000 npm start</code><br>
          &nbsp;&nbsp;<code>PORT=3001 npm start</code><br>
          2. 在两个管理后台同时运行并发测试<br>
          3. 验证最终保存的记录数量 = 两个测试的请求数之和
        </div>
        
        <div id="test-results" style="background: #1e2d45; padding: 15px; border-radius: 8px; font-family: monospace; font-size: 13px; max-height: 400px; overflow-y: auto; margin-top: 15px;">
          <div style="color: #666;">点击按钮开始测试...</div>
        </div>
        <div id="test-status" class="status" style="margin-top: 15px;"></div>
      </div>
    </div>

  </div>

  <script>
    class ApiClient {
      constructor(baseUrl = '') {
        this.baseUrl = baseUrl;
      }
      
      async request(endpoint, options = {}) {
        const url = this.baseUrl + endpoint;
        const defaultOptions = {
          headers: {
            'Content-Type': 'application/json'
          },
          credentials: 'same-origin'
        };
        
        const response = await fetch(url, { ...defaultOptions, ...options });
        
        if (!response.ok) {
          throw new Error(\`HTTP \${response.status}: \${response.statusText}\`);
        }
        
        return response.json();
      }
      
      async get(endpoint) {
        return this.request(endpoint, { method: 'GET' });
      }
      
      async post(endpoint, data) {
        return this.request(endpoint, {
          method: 'POST',
          body: data !== undefined ? JSON.stringify(data) : undefined
        });
      }
      
      async put(endpoint, data) {
        return this.request(endpoint, {
          method: 'PUT',
          body: data !== undefined ? JSON.stringify(data) : undefined
        });
      }
      
      async delete(endpoint) {
        return this.request(endpoint, { method: 'DELETE' });
      }
      
      async upload(endpoint, formData) {
        const url = this.baseUrl + endpoint;
        const response = await fetch(url, {
          method: 'POST',
          body: formData
        });
        
        if (!response.ok) {
          throw new Error(\`HTTP \${response.status}: \${response.statusText}\`);
        }
        
        return response.json();
      }
    }
    
    const api = new ApiClient();

    document.querySelectorAll('.tab').forEach(tab => {
      tab.addEventListener('click', () => {
        document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
        document.querySelectorAll('.tab-content').forEach(c => c.classList.remove('active'));
        tab.classList.add('active');
        document.getElementById('tab-' + tab.dataset.tab).classList.add('active');
      });
    });

    async function saveModes() {
      const modes = {};
      document.querySelectorAll('.mode-card').forEach(card => {
        const mode = card.dataset.mode;
        modes[mode] = {
          label: card.querySelector('h3').textContent.replace('模式', ''),
          duration: parseInt(card.querySelector('.mode-duration').value),
          goldenChance: parseFloat(card.querySelector('.mode-golden').value),
          bombChance: parseFloat(card.querySelector('.mode-bomb').value)
        };
      });
      
      try {
        await api.put('/api/config', { gameModes: modes });
        showStatus('mode-status', '模式配置已保存', 'success');
      } catch (e) {
        showStatus('mode-status', '保存失败: ' + e.message, 'error');
      }
    }

    async function saveDifficulty() {
      const difficulty = {
        minShowTime: parseInt(document.getElementById('diff-minShow').value),
        maxShowTime: parseInt(document.getElementById('diff-maxShow').value),
        extraMoleStart: parseFloat(document.getElementById('diff-extra').value),
        triMoleStart: parseFloat(document.getElementById('diff-tri').value)
      };
      
      try {
        await api.put('/api/config', { difficulty });
        showStatus('diff-status', '难度配置已保存', 'success');
      } catch (e) {
        showStatus('diff-status', '保存失败: ' + e.message, 'error');
      }
    }

    document.getElementById('upload-normal-input').addEventListener('change', async (e) => {
      const file = e.target.files[0];
      if (!file) return;
      
      const formData = new FormData();
      formData.append('icon', file);
      
      try {
        const data = await api.upload('/api/upload/icon/normal', formData);
        if (data.success) {
          document.getElementById('preview-normal').src = data.path;
          showStatus('icon-status', '地鼠图标已更新', 'success');
        }
      } catch (e) {
        showStatus('icon-status', '上传失败: ' + e.message, 'error');
      }
    });

    document.getElementById('upload-hit-input').addEventListener('change', async (e) => {
      const file = e.target.files[0];
      if (!file) return;
      
      const formData = new FormData();
      formData.append('icon', file);
      
      try {
        const data = await api.upload('/api/upload/icon/hit', formData);
        if (data.success) {
          document.getElementById('preview-hit').src = data.path;
          showStatus('icon-status', '打击图标已更新', 'success');
        }
      } catch (e) {
        showStatus('icon-status', '上传失败: ' + e.message, 'error');
      }
    });

    async function resetIcons() {
      if (!confirm('确定要恢复默认图标吗？')) return;
      
      try {
        await api.put('/api/config', { 
          icons: { normal: 'mygame/normal.jpg.png', hit: 'mygame/hit.jpg.png' } 
        });
        document.getElementById('preview-normal').src = 'mygame/normal.jpg.png';
        document.getElementById('preview-hit').src = 'mygame/hit.jpg.png';
        showStatus('icon-status', '已恢复默认图标', 'success');
      } catch (e) {
        showStatus('icon-status', '恢复失败: ' + e.message, 'error');
      }
    }

    function selectMusicType(type) {
      document.querySelectorAll('.music-option').forEach(o => o.classList.remove('active'));
      event.currentTarget.classList.add('active');
      
      const customArea = document.getElementById('custom-music-area');
      if (type === 'file') {
        customArea.style.display = 'block';
      } else {
        customArea.style.display = 'none';
      }
    }

    document.getElementById('music-volume').addEventListener('input', (e) => {
      document.getElementById('volume-value').textContent = e.target.value * 100 + '%';
    });

    document.getElementById('upload-music-input').addEventListener('change', async (e) => {
      const file = e.target.files[0];
      if (!file) return;
      
      const formData = new FormData();
      formData.append('music', file);
      
      try {
        const data = await api.upload('/api/upload/music', formData);
        if (data.success) {
          location.reload();
        }
      } catch (e) {
        showStatus('music-status', '上传失败: ' + e.message, 'error');
      }
    });

    async function saveMusicConfig() {
      const activeOption = document.querySelector('.music-option.active');
      const type = activeOption.querySelector('.music-info h4').textContent.includes('内置') ? 'generated' : 'file';
      const volume = parseFloat(document.getElementById('music-volume').value);
      
      try {
        await api.put('/api/config', { 
          backgroundMusic: { 
            type: type,
            preset: 'ymca',
            volume: volume,
            enabled: true
          } 
        });
        showStatus('music-status', '音乐设置已保存', 'success');
      } catch (e) {
        showStatus('music-status', '保存失败: ' + e.message, 'error');
      }
    }

    async function clearAllHistory() {
      if (!confirm('确定要清除所有历史记录吗？此操作不可撤销！')) return;
      
      try {
        const data = await api.delete('/api/history');
        if (data.success) {
          document.getElementById('history-list').innerHTML = '<div style="color: #666; padding: 20px; text-align: center;">还没有游戏记录</div>';
          showStatus('history-status', '历史记录已清除', 'success');
        }
      } catch (e) {
        showStatus('history-status', '清除失败: ' + e.message, 'error');
      }
    }

    async function runConcurrencyTest() {
      const resultsEl = document.getElementById('test-results');
      const count = parseInt(document.getElementById('test-count').value) || 10;
      
      resultsEl.innerHTML = '<div style="color: #f1c40f;">⏳ 开始并发测试 (' + count + ' 个并发请求)...</div>';
      
      const testId = Date.now() + '_' + Math.random().toString(36).substr(2, 6);
      const results = [];
      
      const requests = [];
      for (let i = 0; i < count; i++) {
        const requestNum = i + 1;
        requests.push(
          api.post('/api/history', {
            score: requestNum * 100,
            mode: 'classic',
            testId: testId,
            requestNum: requestNum,
            pid: 'current'
          }).then(response => {
            results.push({ success: true, requestNum, response });
            resultsEl.innerHTML += '<div style="color: #2ecc71;">✅ 请求 #' + requestNum + ' 成功</div>';
          }).catch(error => {
            results.push({ success: false, requestNum, error: error.message });
            resultsEl.innerHTML += '<div style="color: #e74c3c;">❌ 请求 #' + requestNum + ' 失败: ' + error.message + '</div>';
          })
        );
      }
      
      await Promise.all(requests);
      
      resultsEl.innerHTML += '<div style="color: #aaa; margin-top: 10px;">────────────────────</div>';
      
      const history = await api.get('/api/history');
      const testRecords = history.filter(h => h.testId === testId);
      
      resultsEl.innerHTML += '<div style="color: #3498db;">📊 验证结果:</div>';
      resultsEl.innerHTML += '<div>   测试 ID: ' + testId + '</div>';
      resultsEl.innerHTML += '<div>   发送请求数: ' + count + '</div>';
      resultsEl.innerHTML += '<div>   实际保存数: ' + testRecords.length + '</div>';
      
      const successCount = results.filter(r => r.success).length;
      const failCount = results.filter(r => !r.success).length;
      
      resultsEl.innerHTML += '<div>   请求成功数: ' + successCount + '</div>';
      resultsEl.innerHTML += '<div>   请求失败数: ' + failCount + '</div>';
      
      const savedRequestNums = testRecords.map(h => h.requestNum).sort((a, b) => a - b);
      resultsEl.innerHTML += '<div>   保存的请求号: [' + savedRequestNums.join(', ') + ']</div>';
      
      if (testRecords.length === count) {
        resultsEl.innerHTML += '<div style="color: #2ecc71; margin-top: 10px; font-weight: bold;">✅ 并发测试通过！所有 ' + count + ' 条记录都正确保存。</div>';
        showStatus('test-status', '并发测试通过！', 'success');
      } else {
        resultsEl.innerHTML += '<div style="color: #e74c3c; margin-top: 10px; font-weight: bold;">⚠️ 数据丢失！只保存了 ' + testRecords.length + '/' + count + ' 条记录。</div>';
        showStatus('test-status', '并发测试失败！发生数据丢失。', 'error');
      }
      
      resultsEl.scrollTop = resultsEl.scrollHeight;
    }
    
    async function runLockTest() {
      const resultsEl = document.getElementById('test-results');
      const count = parseInt(document.getElementById('test-count').value) || 10;
      
      resultsEl.innerHTML = '<div style="color: #f1c40f;">⏳ 开始串行锁测试 (' + count + ' 次迭代)...</div>';
      
      try {
        const result = await api.get('/api/lock-test?count=' + count + '&delay=10');
        
        resultsEl.innerHTML += '<div style="color: #3498db;">📊 测试结果:</div>';
        resultsEl.innerHTML += '<div>   测试 ID: ' + result.testId + '</div>';
        resultsEl.innerHTML += '<div>   进程 PID: ' + result.pid + '</div>';
        resultsEl.innerHTML += '<div>   锁策略: ' + result.strategy + '</div>';
        resultsEl.innerHTML += '<div>   总迭代数: ' + result.total + '</div>';
        resultsEl.innerHTML += '<div>   成功: ' + result.success + '</div>';
        resultsEl.innerHTML += '<div>   失败: ' + result.failed + '</div>';
        
        if (result.success === result.total) {
          resultsEl.innerHTML += '<div style="color: #2ecc71; margin-top: 10px; font-weight: bold;">✅ 锁测试通过！</div>';
          showStatus('test-status', '锁测试通过！', 'success');
        } else {
          resultsEl.innerHTML += '<div style="color: #e74c3c; margin-top: 10px; font-weight: bold;">⚠️ 锁测试失败！</div>';
          showStatus('test-status', '锁测试失败！', 'error');
        }
      } catch (e) {
        resultsEl.innerHTML += '<div style="color: #e74c3c;">❌ 测试错误: ' + e.message + '</div>';
        showStatus('test-status', '测试错误: ' + e.message, 'error');
      }
      
      resultsEl.scrollTop = resultsEl.scrollHeight;
    }
    
    async function clearTestHistory() {
      if (!confirm('确定要清除所有测试历史吗？')) return;
      
      try {
        const history = await api.get('/api/history');
        const nonTestHistory = history.filter(h => !h.testId);
        await api.delete('/api/history');
        
        for (const item of nonTestHistory) {
          await api.post('/api/history', item);
        }
        
        document.getElementById('test-results').innerHTML = '<div style="color: #2ecc71;">✅ 测试数据已清除</div>';
        showStatus('test-status', '测试数据已清除', 'success');
      } catch (e) {
        showStatus('test-status', '清除失败: ' + e.message, 'error');
      }
    }

    function showStatus(id, message, type) {
      const el = document.getElementById(id);
      el.textContent = message;
      el.className = 'status ' + type;
      setTimeout(() => {
        el.className = 'status';
      }, 5000);
    }
  </script>
</body>
</html>
  `;
  
  res.send(html);
});

app.listen(PORT, () => {
  console.log('========================================');
  console.log('🎮 压力消消乐 后端服务已启动');
  console.log('========================================');
  console.log('');
  console.log('🌐 游戏地址:  http://localhost:' + PORT);
  console.log('⚙️  后台管理:  http://localhost:' + PORT + '/admin');
  console.log('');
  console.log('🔒 当前锁策略:', LOCK_STRATEGY === 'pessimistic' ? '悲观锁 (proper-lockfile)' : '乐观锁 (版本号 + 重试)');
  console.log('   - 乐观锁: LOCK_STRATEGY=optimistic (默认，推荐多容器)');
  console.log('   - 悲观锁: LOCK_STRATEGY=pessimistic (单机推荐)');
  console.log('');
  console.log('📁 API 接口:');
  console.log('   GET    /api/config          获取配置');
  console.log('   PUT    /api/config          更新配置');
  console.log('   POST   /api/upload/icon/:type  上传图标');
  console.log('   POST   /api/upload/music    上传音乐');
  console.log('   GET    /api/history         获取历史');
  console.log('   POST   /api/history         添加历史');
  console.log('   DELETE /api/history         清除历史');
  console.log('   GET    /api/best/:mode      获取最高分');
  console.log('   PUT    /api/best/:mode      更新最高分');
  console.log('');
  console.log('📊 测试端点:');
  console.log('   GET    /api/health          健康检查（含锁策略信息）');
  console.log('   GET    /api/lock-test       锁功能测试');
  console.log('');
  console.log('💡 多容器部署建议:');
  console.log('   使用默认的乐观锁策略');
  console.log('   所有容器必须共享同一个 data/ 目录');
  console.log('   例如: docker run -v shared-data:/app/data');
  console.log('');
  console.log('========================================');
});
