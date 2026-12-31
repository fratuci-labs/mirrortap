import Cocoa
import WebKit
import Darwin

final class MirrorTapAppDelegate: NSObject, NSApplicationDelegate, NSWindowDelegate, WKNavigationDelegate, WKUIDelegate {
    private var window: NSWindow!
    private var webView: WKWebView!
    private var statusItem: NSStatusItem!
    private var statusStateItem: NSMenuItem!
    private var daemonProcess: Process?
    private var listenPort: UInt16 = 8787
    private var dataDirURL: URL!
    private var logFileHandle: FileHandle?
    private var isQuitting = false

    private var baseURLString: String {
        return "http://127.0.0.1:\(listenPort)"
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
        let currentPID = ProcessInfo.processInfo.processIdentifier
        let others = NSRunningApplication.runningApplications(withBundleIdentifier: "org.mirrortap.macos")
            .filter { $0.processIdentifier != currentPID && !$0.isTerminated }
        if let existing = others.first {
            existing.activate(options: [.activateIgnoringOtherApps])
            NSApp.terminate(nil)
            return
        }

        prepareDirectories()
        listenPort = pickLoopbackPort(preferred: 8787)

        NSApp.setActivationPolicy(.regular)
        setupMainMenu()
        setupStatusBar()
        setupWindow()
        startDaemonAndLoadUI()
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        showMainWindow()
        return true
    }

    func applicationShouldTerminate(_ sender: NSApplication) -> NSApplication.TerminateReply {
        isQuitting = true
        stopDaemon()
        return .terminateNow
    }

    func windowShouldClose(_ sender: NSWindow) -> Bool {
        if isQuitting {
            return true
        }
        // Keep read-only gateway active in the macOS menu bar when closing the window.
        sender.orderOut(nil)
        return false
    }

    private func prepareDirectories() {
        let fm = FileManager.default
        let appSupport = fm.urls(for: .applicationSupportDirectory, in: .userDomainMask).first!
        let root = appSupport.appendingPathComponent("MirrorTap", isDirectory: true)
        dataDirURL = root.appendingPathComponent("data", isDirectory: true)
        try? fm.createDirectory(at: dataDirURL, withIntermediateDirectories: true)

        let logURL = root.appendingPathComponent("mirrortap.log")
        if !fm.fileExists(atPath: logURL.path) {
            fm.createFile(atPath: logURL.path, contents: nil)
        }
        logFileHandle = try? FileHandle(forWritingTo: logURL)
        logFileHandle?.seekToEndOfFile()
    }

    private func pickLoopbackPort(preferred: UInt16) -> UInt16 {
        if isPortAvailable(preferred) {
            return preferred
        }
        let sock = socket(AF_INET, SOCK_STREAM, 0)
        guard sock >= 0 else { return preferred }
        defer { close(sock) }

        var addr = sockaddr_in()
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_port = 0
        addr.sin_addr.s_addr = inet_addr("127.0.0.1")

        let bindRes = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(sock, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bindRes == 0 else { return preferred }

        var len = socklen_t(MemoryLayout<sockaddr_in>.size)
        let nameRes = withUnsafeMutablePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                getsockname(sock, $0, &len)
            }
        }
        guard nameRes == 0 else { return preferred }
        return UInt16(bigEndian: addr.sin_port)
    }

    private func isPortAvailable(_ port: UInt16) -> Bool {
        let sock = socket(AF_INET, SOCK_STREAM, 0)
        guard sock >= 0 else { return false }
        defer { close(sock) }

        var yes: Int32 = 1
        setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &yes, socklen_t(MemoryLayout<Int32>.size))

        var addr = sockaddr_in()
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_port = port.bigEndian
        addr.sin_addr.s_addr = inet_addr("127.0.0.1")

        let res = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(sock, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        return res == 0
    }

    private func setupMainMenu() {
        let mainMenu = NSMenu()

        let appMenuItem = NSMenuItem()
        mainMenu.addItem(appMenuItem)
        let appMenu = NSMenu()
        appMenu.addItem(withTitle: "Abrir Painel MirrorTap", action: #selector(showMainWindow), keyEquivalent: "1")
        appMenu.addItem(withTitle: "Abrir no Navegador", action: #selector(openInBrowser), keyEquivalent: "b")
        appMenu.addItem(NSMenuItem.separator())
        appMenu.addItem(withTitle: "Encerrar MirrorTap", action: #selector(quitApp), keyEquivalent: "q")
        appMenuItem.submenu = appMenu

        let editMenuItem = NSMenuItem()
        mainMenu.addItem(editMenuItem)
        let editMenu = NSMenu(title: "Editar")
        editMenu.addItem(withTitle: "Desfazer", action: Selector(("undo:")), keyEquivalent: "z")
        editMenu.addItem(withTitle: "Refazer", action: Selector(("redo:")), keyEquivalent: "Z")
        editMenu.addItem(NSMenuItem.separator())
        editMenu.addItem(withTitle: "Recortar", action: #selector(NSText.cut(_:)), keyEquivalent: "x")
        editMenu.addItem(withTitle: "Copiar", action: #selector(NSText.copy(_:)), keyEquivalent: "c")
        editMenu.addItem(withTitle: "Colar", action: #selector(NSText.paste(_:)), keyEquivalent: "v")
        editMenu.addItem(withTitle: "Selecionar Tudo", action: #selector(NSText.selectAll(_:)), keyEquivalent: "a")
        editMenuItem.submenu = editMenu

        NSApp.mainMenu = mainMenu
    }

    private func setupStatusBar() {
        statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        if let button = statusItem.button {
            button.title = "MirrorTap"
        }
        let menu = NSMenu()
        statusStateItem = NSMenuItem(title: "Iniciando em 127.0.0.1:\(listenPort)...", action: nil, keyEquivalent: "")
        statusStateItem.isEnabled = false
        menu.addItem(statusStateItem)
        menu.addItem(NSMenuItem.separator())
        menu.addItem(withTitle: "Abrir Painel", action: #selector(showMainWindow), keyEquivalent: "")
        menu.addItem(withTitle: "Abrir no Navegador Padrão", action: #selector(openInBrowser), keyEquivalent: "")
        menu.addItem(withTitle: "Abrir Pasta de Dados", action: #selector(openDataFolder), keyEquivalent: "")
        menu.addItem(NSMenuItem.separator())
        menu.addItem(withTitle: "Encerrar MirrorTap", action: #selector(quitApp), keyEquivalent: "q")
        statusItem.menu = menu
    }

    private func setupWindow() {
        let rect = NSRect(x: 0, y: 0, width: 1120, height: 780)
        window = NSWindow(
            contentRect: rect,
            styleMask: [.titled, .closable, .miniaturizable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.title = "mirrortap — Read-Only Multichannel Webhook Gateway (127.0.0.1:\(listenPort))"
        window.center()
        window.delegate = self
        window.backgroundColor = NSColor(calibratedRed: 0.06, green: 0.08, blue: 0.10, alpha: 1.0)

        let cfg = WKWebViewConfiguration()
        webView = WKWebView(frame: rect, configuration: cfg)
        webView.autoresizingMask = [.width, .height]
        webView.navigationDelegate = self
        webView.uiDelegate = self
        webView.setValue(false, forKey: "drawsBackground")

        let loadingHTML = """
        <!doctype html><html><body style="background:#0f1419;color:#8b9bb0;font-family:-apple-system,sans-serif;display:flex;align-items:center;justify-content:center;height:100vh;margin:0">
        <div>Iniciando gateway somente leitura em \(baseURLString)...</div>
        </body></html>
        """
        webView.loadHTMLString(loadingHTML, baseURL: nil)
        window.contentView = webView
        window.makeKeyAndOrderFront(nil)
        NSApp.activate(ignoringOtherApps: true)
    }

    private func startDaemonAndLoadUI() {
        guard let resURL = Bundle.main.resourceURL else { return }
        let binURL = resURL.appendingPathComponent("bin/mirrortap")
        guard FileManager.default.isExecutableFile(atPath: binURL.path) else {
            let errHTML = "<body style='background:#0f1419;color:#ef4444;font-family:-apple-system;padding:32px'>Binário interno não encontrado em \(binURL.path)</body>"
            webView.loadHTMLString(errHTML, baseURL: nil)
            return
        }

        let proc = Process()
        proc.executableURL = binURL
        proc.arguments = [
            "--listen", "127.0.0.1:\(listenPort)",
            "--data-dir", dataDirURL.path
        ]
        var env = ProcessInfo.processInfo.environment
        let extraPath = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
        if let existingPath = env["PATH"], !existingPath.isEmpty {
            env["PATH"] = "\(extraPath):\(existingPath)"
        } else {
            env["PATH"] = extraPath
        }
        proc.environment = env
        if let fh = logFileHandle {
            proc.standardOutput = fh
            proc.standardError = fh
        }

        do {
            try proc.run()
            daemonProcess = proc
            waitForHealthAndLoad(attempt: 0)
        } catch {
            let errHTML = "<body style='background:#0f1419;color:#ef4444;font-family:-apple-system;padding:32px'>Falha ao iniciar mirrortap: \(error.localizedDescription)</body>"
            webView.loadHTMLString(errHTML, baseURL: nil)
        }
    }

    private func waitForHealthAndLoad(attempt: Int) {
        guard let healthURL = URL(string: "\(baseURLString)/healthz") else { return }
        var req = URLRequest(url: healthURL)
        req.timeoutInterval = 0.6
        URLSession.shared.dataTask(with: req) { [weak self] _, resp, _ in
            guard let self = self else { return }
            if let http = resp as? HTTPURLResponse, http.statusCode == 200 {
                DispatchQueue.main.async {
                    self.statusStateItem.title = "Ativo (Somente Leitura) • 127.0.0.1:\(self.listenPort)"
                    if let uiURL = URL(string: "\(self.baseURLString)/") {
                        self.webView.load(URLRequest(url: uiURL))
                    }
                }
                return
            }
            if attempt < 40 {
                DispatchQueue.global().asyncAfter(deadline: .now() + 0.25) {
                    self.waitForHealthAndLoad(attempt: attempt + 1)
                }
            }
        }.resume()
    }

    private func stopDaemon() {
        guard let proc = daemonProcess else { return }
        daemonProcess = nil
        if proc.isRunning {
            proc.terminate()
            let deadline = Date().addingTimeInterval(2.0)
            while proc.isRunning && Date() < deadline {
                Thread.sleep(forTimeInterval: 0.05)
            }
            if proc.isRunning {
                kill(proc.processIdentifier, SIGKILL)
            }
        }
        try? logFileHandle?.close()
    }

    @objc private func showMainWindow() {
        window.makeKeyAndOrderFront(nil)
        NSApp.activate(ignoringOtherApps: true)
    }

    @objc private func openInBrowser() {
        if let url = URL(string: "\(baseURLString)/") {
            NSWorkspace.shared.open(url)
        }
    }

    @objc private func openDataFolder() {
        NSWorkspace.shared.open(dataDirURL)
    }

    @objc private func quitApp() {
        isQuitting = true
        NSApp.terminate(nil)
    }

    // MARK: - WKNavigationDelegate (strictly lock in-app WebView to 127.0.0.1)
    func webView(_ webView: WKWebView, decidePolicyFor navigationAction: WKNavigationAction, decisionHandler: @escaping (WKNavigationActionPolicy) -> Void) {
        guard let url = navigationAction.request.url else {
            decisionHandler(.cancel)
            return
        }
        if url.scheme == "about" || url.host == "127.0.0.1" || url.host == "localhost" {
            decisionHandler(.allow)
        } else {
            NSWorkspace.shared.open(url)
            decisionHandler(.cancel)
        }
    }

    // MARK: - WKUIDelegate (native alert & confirm dialogs for settings/channel actions)
    func webView(_ webView: WKWebView, runJavaScriptAlertPanelWithMessage message: String, initiatedByFrame frame: WKFrameInfo, completionHandler: @escaping () -> Void) {
        let alert = NSAlert()
        alert.messageText = "MirrorTap"
        alert.informativeText = message
        alert.addButton(withTitle: "OK")
        alert.beginSheetModal(for: window) { _ in completionHandler() }
    }

    func webView(_ webView: WKWebView, runJavaScriptConfirmPanelWithMessage message: String, initiatedByFrame frame: WKFrameInfo, completionHandler: @escaping (Bool) -> Void) {
        let alert = NSAlert()
        alert.messageText = "Confirmar"
        alert.informativeText = message
        alert.addButton(withTitle: "Confirmar")
        alert.addButton(withTitle: "Cancelar")
        alert.beginSheetModal(for: window) { resp in
            completionHandler(resp == .alertFirstButtonReturn)
        }
    }
}

let app = NSApplication.shared
let delegate = MirrorTapAppDelegate()
app.delegate = delegate
app.run()
