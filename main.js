/* 前沿学术论文推送 - Obsidian 插件（内嵌工作台 + 本地后端生命周期管理） */
const { Plugin, PluginSettingTab, Setting, ItemView, Notice } = require('obsidian');
const fs = require('fs');
const os = require('os');
const path = require('path');
const http = require('http');
const { spawn } = require('child_process');

let electronShell = null;
try { electronShell = require('electron').shell; } catch (_) { electronShell = null; }

const VIEW_TYPE = 'frontier-paper-push-view';
const DEFAULT_PORT = 8792;

function expandHome(p) {
  if (!p) return '';
  if (p === '~') return os.homedir();
  if (p.startsWith('~/')) return path.join(os.homedir(), p.slice(2));
  return p;
}

function httpGetJson(port, route, timeoutMs = 1500) {
  return new Promise((resolve) => {
    let settled = false;
    const done = (val) => { if (!settled) { settled = true; resolve(val); } };
    let req;
    try {
      req = http.get({ host: '127.0.0.1', port, path: route, timeout: timeoutMs }, (res) => {
        let body = '';
        res.setEncoding('utf-8');
        res.on('data', (chunk) => {
          if (settled) return;
          body += chunk;
          if (body.length > 4 * 1024 * 1024) { done(null); req.destroy(); }
        });
        res.on('end', () => {
          try { done(JSON.parse(body)); } catch (_) { done({ __httpNonJson: res.statusCode || 0 }); }
        });
        res.on('error', () => done(null));
      });
      req.on('timeout', () => { done(null); req.destroy(); });
      req.on('error', () => done(null));
      req.on('close', () => { if (!settled) done(null); });
    } catch (_) { done(null); }
  });
}

function canonPath(p) {
  if (!p) return '';
  try { return fs.realpathSync(p); } catch (_) { return path.resolve(p); }
}

class DigestView extends ItemView {
  constructor(leaf, plugin) {
    super(leaf);
    this.plugin = plugin;
    this._frame = null;
    this._statusEl = null;
    this._expectedOrigin = '';
    this._connectSeq = 0;
    this._themeObserver = null;
    this._themeTimer = null;
    this._boundMsg = (ev) => this._onWindowMessage(ev);
  }

  getViewType() { return VIEW_TYPE; }
  getDisplayText() { return '前沿学术论文推送'; }
  getIcon() { return 'newspaper'; }

  async onOpen() {
    const root = this.containerEl.children[1];
    root.empty();
    root.addClass('pd-view-root');

    const bar = root.createDiv({ cls: 'pd-toolbar' });
    const left = bar.createDiv({ cls: 'pd-toolbar-left' });
    left.createSpan({ cls: 'pd-toolbar-title', text: '前沿学术论文推送' });
    const dirSpan = left.createSpan({ cls: 'pd-toolbar-dir', text: `数据目录：${this.plugin.getDataDir()}` });
    dirSpan.title = this.plugin.getDataDir();

    const btns = bar.createDiv({ cls: 'pd-toolbar-btns' });
    const btnRefresh = btns.createEl('button', { cls: 'mod-cta', text: '刷新页面' });
    btnRefresh.onclick = () => this.reloadFrame();
    const btnBrowser = btns.createEl('button', { text: '在浏览器打开' });
    btnBrowser.onclick = () => {
      if (!this._pageUrl) { new Notice('本地服务正在启动，请稍候再试'); return; }
      if (electronShell) electronShell.openExternal(this._pageUrl);
      else window.open(this._pageUrl, '_blank');
    };

    this._statusEl = root.createDiv({ cls: 'pd-status', text: '正在连接本地论文推送服务…' });
    this._frame = root.createEl('iframe', { cls: 'pd-frame' });
    this._frame.style.display = 'none';

    if (this.plugin._idleStopTimer) { clearTimeout(this.plugin._idleStopTimer); this.plugin._idleStopTimer = null; }
    window.addEventListener('message', this._boundMsg);
    this._startThemeWatch();
    this.connect();
  }

  async onClose() {
    window.removeEventListener('message', this._boundMsg);
    this._stopThemeWatch();
    if (this.plugin._idleStopTimer) clearTimeout(this.plugin._idleStopTimer);
    if (this.plugin._unloading) return;
    this.plugin._idleStopTimer = setTimeout(() => {
      this.plugin._idleStopTimer = null;
      if (this.plugin.app.workspace.getLeavesOfType(VIEW_TYPE).length === 0) {
        this.plugin.stopOwnBackend().catch(() => {});
      }
    }, 800);
    this.plugin._idleStopTimer.unref();
    this._connectSeq++;
    if (this._frame) this._frame.onload = null;
    this._frame = null;
    this._statusEl = null;
  }

  _collectObsTheme() {
    const cs = getComputedStyle(document.body);
    const dcs = getComputedStyle(document.documentElement);
    const pick = (name) => (cs.getPropertyValue(name) || dcs.getPropertyValue(name) || '').trim();
    const pairs = [
      ['bgPrimary', '--background-primary'],
      ['bgSecondary', '--background-secondary'],
      ['border', '--background-modifier-border'],
      ['borderHover', '--background-modifier-border-hover'],
      ['hoverBg', '--background-modifier-hover'],
      ['btnBg', '--interactive-normal'],
      ['btnHover', '--interactive-hover'],
      ['accent', '--interactive-accent'],
      ['accentHover', '--interactive-accent-hover'],
      ['onAccent', '--text-on-accent'],
      ['text', '--text-normal'],
      ['muted', '--text-muted'],
      ['faint', '--text-faint'],
      ['textAccent', '--text-accent'],
      ['fontUi', '--font-interface'],
      ['fontMono', '--font-monospace'],
    ];
    const vars = {};
    for (const [k, cssName] of pairs) {
      const v = pick(cssName);
      if (v && v.length < 200 && !/[;{}]/.test(v) && !/url\(/i.test(v) && v.indexOf('var(') === -1) vars[k] = v;
    }
    return {
      mode: document.body.classList.contains('theme-dark') ? 'dark' : 'light',
      vars,
    };
  }

  _pushObsTheme() {
    if (!this._frame || !this._frame.contentWindow || !this._expectedOrigin) return;
    try {
      const t = this._collectObsTheme();
      this._frame.contentWindow.postMessage({ source: 'obsidian-host', type: 'obs-theme', mode: t.mode, vars: t.vars }, this._expectedOrigin);
    } catch (_) {}
  }

  _startThemeWatch() {
    this._stopThemeWatch();
    const schedule = () => {
      if (this._themeTimer) clearTimeout(this._themeTimer);
      this._themeTimer = setTimeout(() => { this._themeTimer = null; this._pushObsTheme(); }, 150);
      if (this._themeTimer.unref) this._themeTimer.unref();
    };
    this._themeObserver = new MutationObserver(schedule);
    this._themeObserver.observe(document.body, { attributes: true, attributeFilter: ['class', 'style'] });
    this._themeObserver.observe(document.documentElement, { attributes: true, attributeFilter: ['style'] });
  }

  _stopThemeWatch() {
    if (this._themeObserver) { this._themeObserver.disconnect(); this._themeObserver = null; }
    if (this._themeTimer) { clearTimeout(this._themeTimer); this._themeTimer = null; }
  }

  _buildUrl(baseUrl) {
    const vaultBase = this.app.vault.adapter.getBasePath();
    const staging = path.join(vaultBase, '_staging');
    return `${baseUrl}/?obsidian=1&vault_root=${encodeURIComponent(vaultBase)}&staging_dir=${encodeURIComponent(staging)}`;
  }

  reloadFrame() {
    if (!this._pageUrl || !this._frame) { this.connect(); return; }
    const frame = this._frame;
    this._statusEl.style.display = 'flex';
    this._statusEl.empty();
    this._statusEl.setText('正在刷新工作台…');
    frame.style.display = 'none';
    const seq = ++this._connectSeq;
    frame.onload = () => {
      if (seq !== this._connectSeq || this._frame !== frame) return;
      this._statusEl.style.display = 'none';
      frame.style.display = 'block';
      this._pushObsTheme();
    };
    frame.setAttribute('src', this._pageUrl);
  }

  async connect() {
    const seq = ++this._connectSeq;
    this._statusEl.style.display = 'flex';
    this._statusEl.empty();
    this._statusEl.removeClass('pd-status-error');
    this._statusEl.setText('正在启动或连接本地论文推送服务（首次启动约 1–3 秒）…');
    this._frame.style.display = 'none';
    try {
      const baseUrl = await this.plugin.ensureBackend();
      if (seq !== this._connectSeq || !this._frame) return;
      this._expectedOrigin = new URL(baseUrl).origin;
      this._pageUrl = this._buildUrl(baseUrl);
      const frame = this._frame;
      frame.onload = () => {
        if (seq !== this._connectSeq || this._frame !== frame) return;
        this._statusEl.style.display = 'none';
        frame.style.display = 'block';
        this._pushObsTheme();
      };
      frame.setAttribute('src', this._pageUrl);
    } catch (err) {
      if (seq !== this._connectSeq || !this._statusEl) return;
      this._statusEl.empty();
      this._statusEl.createDiv({ cls: 'pd-status-error', text: '本地服务连接失败：' + (err && err.message ? err.message : String(err)) });
      const retry = this._statusEl.createEl('button', { cls: 'mod-cta', text: '重试连接' });
      retry.onclick = () => this.connect();
    }
  }

  async _onWindowMessage(ev) {
    if (!this._frame || ev.source !== this._frame.contentWindow) return;
    if (this._expectedOrigin && ev.origin !== this._expectedOrigin) return;
    const d = ev.data;
    if (!d || typeof d !== 'object' || d.source !== 'frontier-paper-push') return;

    if (d.type === 'open-external') {
      const u = String(d.url || '');
      if (/^https?:\/\//i.test(u)) {
        if (electronShell) electronShell.openExternal(u);
        else window.open(u, '_blank');
      }
      return;
    }

    if (d.type === 'open-vault-file') {
      const rawRel = String(d.path || '').replace(/\\/g, '/');
      const rel = path.posix.normalize(rawRel);
      if (!rel || rel.startsWith('/') || rel.startsWith('..')) {
        new Notice('文件路径不合法，未打开');
        return;
      }
      // 新写入的 PDF 等 Obsidian 文件索引器发现，最多重试约 2.5 秒
      let file = this.app.vault.getAbstractFileByPath(rel);
      for (let i = 0; i < 10 && !file; i++) {
        await new Promise((r) => setTimeout(r, 250));
        file = this.app.vault.getAbstractFileByPath(rel);
      }
      if (!file) {
        new Notice('已保存文件，但 Obsidian 尚未索引完成：' + rel);
        return;
      }
      const leaf = this.app.workspace.getLeaf('tab');
      await leaf.openFile(file);
    }
  }
}

class PaperDigestPlugin extends Plugin {
  getVaultBase() { return this.app.vault.adapter.getBasePath(); }

  _resolvePluginRoot() {
    const rawDir = path.resolve(this.getVaultBase(), this.manifest.dir);
    let realDir = rawDir;
    try { realDir = fs.realpathSync(rawDir); } catch (_) {}
    for (const cand of [realDir, rawDir]) {
      if (fs.existsSync(path.join(cand, 'app', 'server.py'))) return cand;
    }
    return realDir;
  }

  async onload() {
    this._pluginRoot = this._resolvePluginRoot();
    this.defaultDataDir = path.join(this._pluginRoot, 'data');
    this.appDir = path.join(this._pluginRoot, 'app');
    this.pythonBin = path.join(this._pluginRoot, 'runtime', '.venv', 'bin', 'python');
    this.proc = null;
    this.startedByUs = false;
    this._unloading = false;
    this._idleStopTimer = null;
    this._startingPromise = null;

    const saved = await this.loadData();
    this.settings = Object.assign({ dataDir: this.defaultDataDir, port: DEFAULT_PORT, autoOpenOnce: false }, saved || {});
    if (!saved || !saved.dataDir) {
      this.settings.dataDir = this.defaultDataDir;
      this.settings.autoOpenOnce = true;
      await this.saveData(this.settings);
    }

    this.registerView(VIEW_TYPE, (leaf) => new DigestView(leaf, this));
    this.addRibbonIcon('newspaper', '前沿学术论文推送', () => this.activateView());
    this.addCommand({ id: 'open-paper-push', name: '打开前沿学术论文推送工作台', callback: () => this.activateView() });
    this.addSettingTab(new PaperDigestSettingTab(this.app, this));

    this.app.workspace.onLayoutReady(() => {
      if (this.settings.autoOpenOnce) {
        this.settings.autoOpenOnce = false;
        this.saveData(this.settings);
        this.activateView();
      }
    });
  }

  onunload() {
    this._unloading = true;
    if (this._idleStopTimer) { clearTimeout(this._idleStopTimer); this._idleStopTimer = null; }
    this.app.workspace.detachLeavesOfType(VIEW_TYPE);
    // 只回收本插件拉起的子进程；外部手动启动的服务不碰
    const child = this.proc;
    this.proc = null;
    this.startedByUs = false;
    if (child && child.exitCode === null) {
      try { child.kill('SIGTERM'); } catch (_) {}
      const timer = setTimeout(() => {
        if (child.exitCode === null) { try { child.kill('SIGKILL'); } catch (_) {} }
      }, 3000);
      timer.unref();
      child.once('exit', () => clearTimeout(timer));
    }
  }

  getDataDir() {
    return path.resolve(expandHome(this.settings.dataDir || this.defaultDataDir));
  }

  getPort() {
    const n = parseInt(this.settings.port, 10);
    return Number.isFinite(n) && n >= 1024 && n <= 65535 ? n : DEFAULT_PORT;
  }

  getBaseUrl() { return `http://127.0.0.1:${this.getPort()}`; }

  async activateView() {
    const existing = this.app.workspace.getLeavesOfType(VIEW_TYPE);
    let leaf;
    if (existing.length) {
      leaf = existing[0];
      this.app.workspace.revealLeaf(leaf);
    } else {
      leaf = this.app.workspace.getLeaf('tab');
      await leaf.setViewState({ type: VIEW_TYPE, active: true });
      this.app.workspace.revealLeaf(leaf);
    }
  }

  stopOwnBackend() {
    if (this.proc && this.proc.exitCode === null) {
      const child = this.proc;
      return this._stopChild(child).then(() => {
        if (this.proc === child) { this.proc = null; this.startedByUs = false; }
      });
    }
    return Promise.resolve();
  }

  ensureBackend() {
    if (!this._startingPromise) {
      this._startingPromise = this._ensureBackendInner().finally(() => { this._startingPromise = null; });
    }
    return this._startingPromise;
  }

  _runCmd(cmd, args) {
    return new Promise((resolve) => {
      let out = '';
      let settled = false;
      let child;
      const done = (code) => {
        if (settled) return;
        settled = true;
        resolve({ code: typeof code === 'number' ? code : -1, output: out });
      };
      try {
        child = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'pipe'] });
      } catch (err) {
        done(-1);
        return;
      }
      const append = (d) => { if (out.length < 16000) out += String(d); };
      if (child.stdout) child.stdout.on('data', append);
      if (child.stderr) child.stderr.on('data', append);
      child.on('error', (err) => { out += '\n' + String((err && err.message) || err); done(-1); });
      child.on('close', (code) => done(code));
    });
  }

  async _findBasePython() {
    const home = os.homedir();
    const candidates = [];
    if (process.env.PAPER_DIGEST_PYTHON) candidates.push(process.env.PAPER_DIGEST_PYTHON);
    candidates.push(
      'python3',
      '/opt/homebrew/bin/python3',
      '/usr/local/bin/python3',
      path.join(home, 'tools/miniconda3/bin/python3'),
      path.join(home, 'miniconda3/bin/python3'),
      path.join(home, 'anaconda3/bin/python3'),
      path.join(home, '.pyenv/shims/python3'),
      '/Library/Frameworks/Python.framework/Versions/Current/bin/python3',
      '/usr/bin/python3',
    );
    for (const cand of candidates) {
      const r = await this._runCmd(cand, ['-c', 'import sys, venv; raise SystemExit(0 if sys.version_info >= (3, 10) else 1)']);
      if (r.code === 0) return cand;
    }
    return null;
  }

  async _ensurePythonEnv() {
    const venvDir = path.dirname(path.dirname(this.pythonBin));
    const marker = path.join(venvDir, '.deps-ready');
    if (fs.existsSync(this.pythonBin) && fs.existsSync(marker)) return;
    if (fs.existsSync(this.pythonBin)) {
      const chk = await this._runCmd(this.pythonBin, ['-c', 'import reportlab']);
      if (chk.code === 0) {
        try { fs.writeFileSync(marker, 'ok\n'); } catch (_) {}
        return;
      }
    }
    const notice = (typeof Notice === 'function')
      ? new Notice('前沿学术论文推送：首次运行正在准备 Python 环境并安装依赖（约 1–2 分钟），完成后自动打开工作台…', 0)
      : null;
    try {
      const basePy = await this._findBasePython();
      if (!basePy) {
        throw new Error('未找到 Python 3.9+。请先安装 python3，或设置环境变量 PAPER_DIGEST_PYTHON 指向 python3 可执行文件后重试。');
      }
      fs.mkdirSync(path.dirname(venvDir), { recursive: true });
      if (fs.existsSync(venvDir)) fs.rmSync(venvDir, { recursive: true, force: true });
      const r1 = await this._runCmd(basePy, ['-m', 'venv', venvDir]);
      if (r1.code !== 0 || !fs.existsSync(this.pythonBin)) {
        try { fs.rmSync(venvDir, { recursive: true, force: true }); } catch (_) {}
        throw new Error('创建 Python 虚拟环境失败：\n' + r1.output.slice(-800));
      }
      const reqFile = path.join(this._pluginRoot, 'requirements.txt');
      const r2 = await this._runCmd(this.pythonBin, ['-m', 'pip', 'install', '--disable-pip-version-check', '-r', reqFile]);
      if (r2.code !== 0) {
        throw new Error('安装 Python 依赖失败（可手动运行 ' + this.pythonBin + ' -m pip install -r ' + reqFile + ' 后重试）：\n' + r2.output.slice(-800));
      }
      fs.writeFileSync(marker, 'ok\n');
    } finally {
      if (notice && typeof notice.hide === 'function') notice.hide();
    }
  }

  async _ensureBackendInner() {
    if (!fs.existsSync(path.join(this.appDir, 'server.py'))) throw new Error(`找不到后端程序：${this.appDir}`);

    const port = this.getPort();
    const dataDir = this.getDataDir();
    fs.mkdirSync(dataDir, { recursive: true });

    const h = await httpGetJson(port, '/api/health', 1200);
    if (h && h.ok && h.service === 'arxiv-paper-web-digest') {
      const st = await httpGetJson(port, '/api/settings', 1500);
      const runningDir = st && st.data_dir ? canonPath(String(st.data_dir)) : '';
      if (!runningDir || runningDir === canonPath(dataDir)) {
        return this.getBaseUrl(); // 已是同数据目录的服务（如本插件先前启动的），直接复用
      }
      if (this.proc && this.proc.exitCode === null && this.startedByUs) {
        await this._stopChild(this.proc);
        this.proc = null;
      } else {
        throw new Error(`端口 ${port} 正被使用另一数据目录的服务占用（${runningDir}）。请在设置中改回原数据目录，或修改插件端口。`);
      }
    } else if (h !== null) {
      throw new Error(`端口 ${port} 被非本应用的服务占用，请在插件设置中修改端口。`);
    } else if (this.proc && this.proc.exitCode === null) {
      // 进程在但尚未响应健康检查：可能是正在重启中，先等它就绪
      for (let i = 0; i < 20; i++) {
        await new Promise((r) => setTimeout(r, 300));
        const hh = await httpGetJson(port, '/api/health', 800);
        if (hh && hh.ok) return this.getBaseUrl();
        if (this.proc && this.proc.exitCode !== null) break;
      }
      if (this.proc) { await this._stopChild(this.proc); this.proc = null; }
    }

    await this._ensurePythonEnv();

    // 拉起新的后端子进程
    const logFile = path.join(dataDir, 'server.log');
    const logFd = fs.openSync(logFile, 'a');
    let child;
    try {
      child = spawn(this.pythonBin, [
        path.join(this.appDir, 'server.py'),
        '--host', '127.0.0.1',
        '--port', String(port),
        '--data-dir', dataDir,
        '--parent-pid', String(process.pid),
      ], {
        cwd: this.appDir,
        stdio: ['ignore', logFd, logFd],
        env: Object.assign({}, process.env, { PYTHONUNBUFFERED: '1', PAPER_DIGEST_DATA_DIR: dataDir }),
      });
    } finally {
      fs.closeSync(logFd);
    }
    this.proc = child;
    this.startedByUs = true;
    child.on('exit', () => {
      if (this.proc === child) { this.proc = null; this.startedByUs = false; }
    });
    child.on('error', () => {
      if (this.proc === child) { this.proc = null; this.startedByUs = false; }
    });

    for (let i = 0; i < 50; i++) {
      await new Promise((r) => setTimeout(r, 300));
      const hh = await httpGetJson(port, '/api/health', 1000);
      if (hh && hh.ok) return this.getBaseUrl();
      if (child.exitCode !== null) break;
    }
    if (child.exitCode === null) await this._stopChild(child);
    if (this.proc === child) this.proc = null;
    throw new Error(`后端启动未成功（详细日志见 ${logFile}）`);
  }

  _stopChild(child) {
    return new Promise((resolve) => {
      let done = false;
      const finish = () => { if (!done) { done = true; clearTimeout(timer); resolve(); } };
      const timer = setTimeout(() => {
        if (child.exitCode === null) { try { child.kill('SIGKILL'); } catch (_) {} }
        setTimeout(finish, 500).unref();
      }, 3000);
      child.once('exit', finish);
      try { child.kill('SIGTERM'); } catch (_) { finish(); }
    });
  }

  async reloadOpenViews() {
    const leaves = this.app.workspace.getLeavesOfType(VIEW_TYPE);
    for (const leaf of leaves) {
      if (leaf.view && typeof leaf.view.connect === 'function') {
        leaf.view.connect();
      }
    }
  }
}

class PaperDigestSettingTab extends PluginSettingTab {
  constructor(app, plugin) {
    super(app, plugin);
    this.plugin = plugin;
  }

  display() {
    const { containerEl } = this;
    containerEl.empty();
    containerEl.createEl('h2', { text: '前沿学术论文推送' });

    containerEl.createEl('p', {
      text: `插件程序与默认数据都放在：${this.plugin._pluginRoot}。以下「数据存放目录」决定数据库、缓存、PDF、API Key 配置文件的实际位置，可手动改成任意文件夹。`,
      cls: 'setting-item-description',
    });

    const infoBox = containerEl.createDiv({ cls: 'pd-info-box' });
    infoBox.style.cssText = 'padding:10px 12px;border:1px solid var(--background-modifier-border);border-radius:8px;font-size:12px;line-height:1.8;color:var(--text-muted);margin-bottom:14px;';
    const renderInfo = () => {
      infoBox.innerHTML = '';
      const db = path.join(this.plugin.getDataDir(), 'pushed_history.db');
      [
        `数据库文件（去重库 + 有价值论文库）：${db}`,
        `API Key 与模型配置文件：${path.join(this.plugin.getDataDir(), 'settings.json')}`,
        `主题配置文件：${path.join(this.plugin.getDataDir(), 'topics.json')}`,
        `「精读这篇」存放位置：${path.join(this.plugin.getVaultBase(), '_staging')}`,
      ].forEach((t) => {
        const line = document.createElement('div');
        line.textContent = t;
        infoBox.appendChild(line);
      });
    };
    renderInfo();

    let pendingDir = this.plugin.getDataDir();
    new Setting(containerEl)
      .setName('数据存放目录')
      .setDesc('必须是绝对路径（支持 ~ 开头）。改到新空目录会自动建空库；如需旧的推送历史，可在页面「已推送库 / 导入导出」里导入备份，或用旧目录文件整体覆盖后再切。旧目录不会被自动移动或删除。')
      .addText((text) => {
        text.setPlaceholder(this.plugin.defaultDataDir).setValue(pendingDir).onChange((v) => { pendingDir = v; });
        text.inputEl.style.width = '100%';
      });

    let pendingPort = String(this.plugin.getPort());
    new Setting(containerEl)
      .setName('本地服务端口')
      .setDesc(`仅监听本机 127.0.0.1，默认 ${DEFAULT_PORT}（与 8790 网页版互不冲突）。修改后点下方「保存并应用」一并生效。`)
      .addText((text) => {
        text.setValue(pendingPort).onChange((v) => { pendingPort = v; });
      });

    new Setting(containerEl)
      .setName('应用数据目录设置')
      .setDesc('保存并重启本插件管理的后端服务，已在页面中打开的插件标签会自动重新连接。')
      .addButton((btn) => btn.setButtonText('保存并应用').setCta().onClick(async () => {
        const target = path.resolve(expandHome(pendingDir.trim()));
        if (!target || target === path.parse(target).root) {
          new Notice('请填写具体的数据文件夹路径（不能直接填根目录）');
          return;
        }
        const portNum = parseInt(String(pendingPort).trim(), 10);
        if (!Number.isFinite(portNum) || portNum < 1024 || portNum > 65535) {
          new Notice('端口必须是 1024–65535 之间的整数');
          return;
        }
        try {
          fs.mkdirSync(target, { recursive: true });
          this.plugin.settings.dataDir = target;
          this.plugin.settings.port = portNum;
          await this.plugin.saveData(this.plugin.settings);
          await this.plugin.stopOwnBackend();
          this.plugin.reloadOpenViews();
          renderInfo();
          new Notice(`已切换到数据目录：${target}`);
        } catch (e) {
          new Notice('切换数据目录失败：' + (e.message || String(e)));
        }
      }))
      .addButton((btn) => btn.setButtonText('恢复默认').onClick(() => {
        pendingDir = this.plugin.defaultDataDir;
        pendingPort = String(DEFAULT_PORT);
        this.display();
        new Notice('已填入默认路径与端口，点击「保存并应用」后生效');
      }));

    new Setting(containerEl)
      .setName('在 Finder 中打开数据目录')
      .setDesc('直接查看数据库、缓存与报告文件')
      .addButton((btn) => btn.setButtonText('打开文件夹').onClick(() => {
        const dir = this.plugin.getDataDir();
        try { fs.mkdirSync(dir, { recursive: true }); } catch (_) {}
        if (electronShell) electronShell.openPath(dir);
      }));
  }
}

module.exports = PaperDigestPlugin;
