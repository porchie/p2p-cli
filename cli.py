import argparse
import logging
import os
import sys
import textwrap
import threading
import time
from peer_registry import PeerRegistry
from file_manager  import FileManager
from server import PeerServer
from client import PeerClient, SearchResult



def _setup_logging(verbose, log_file="peer.log"):
    """Configure root logger with a file handler and a console handler.

    :param verbose: When ``True`` the log level is set to ``DEBUG``;
        otherwise ``INFO`` is used.
    :type verbose: bool
    :param log_file: Path to the log file.
    :type log_file: str
    """
    level = logging.DEBUG if verbose else logging.INFO
    fmt = "%(asctime)s  %(levelname)-8s  %(name)s  %(message)s"

    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(logging.Formatter(fmt, datefmt="%H:%M:%S"))
    file_handler.setLevel(level)

    console_handler = logging.StreamHandler(sys.stderr)
    console_handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    console_handler.setLevel(logging.WARNING)

    root = logging.getLogger()
    root.setLevel(level)
    root.addHandler(file_handler)
    root.addHandler(console_handler)


log = logging.getLogger("cli")

def _enable_ansi_windows():
    """Enable ANSI escape-code processing on Windows consoles.
       Specifically because Powershell likes to lie about being a TTY.
    """
    if os.name != "nt":
        return
    try:
        import ctypes
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-11)  
        mode = ctypes.c_ulong()
        kernel32.GetConsoleMode(handle, ctypes.byref(mode))
        kernel32.SetConsoleMode(handle, mode.value | 0x0004)
    except Exception:
        pass
 
_enable_ansi_windows()

def _c(text, code):
    """Wrap *text* in an ANSI escape sequence if stdout is a TTY.

    :param text: The string to colour.
    :type text: str
    :param code: ANSI SGR parameter string 
    :type code: str
    :returns: The escaped string, or *text* unchanged if not a TTY.
    :rtype: str
    """
    if not sys.stdout.isatty():
        return text
    return f"\033[{code}m{text}\033[0m"


def _bold(t):   return _c(t, "1")
def _green(t):  return _c(t, "32")
def _yellow(t): return _c(t, "33")
def _red(t):    return _c(t, "31")
def _cyan(t):   return _c(t, "36")
def _dim(t):    return _c(t, "2")


def _fmt_size(n):
    """Format a byte count as a human-readable string.

    :param n: Size in bytes.
    :type n: int or float
    :returns: Formatted string.
    :rtype: str
    """
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _hr(char="-", width=60):
    """Return a horizontal rule string that is dimmed.

    :param char: Character to repeat.
    :type char: str
    :param width: Total number of characters.
    :type width: int
    :returns: A dimmed string of *width* of *char*.
    :rtype: str
    """
    return _dim(char * width)


def _make_progress_callback():
    """Create a callback that prints a live progress bar for chunk downloads.

    :returns: A callable that accepts a progress object.
    :rtype: callable
    """
    last_print = [0.0]

    def callback(progress):
        now = time.time()
        if now - last_print[0] < 0.25 and progress.done_chunks < progress.total_chunks:
            return
        last_print[0] = now

        pct  = progress.percent
        done = int(pct / 5)
        bar  = "#" * done + "-" * (20 - done)
        line = (f"\r  {_cyan(bar)}  {pct:5.1f}%  "
                f"{progress.done_chunks}/{progress.total_chunks} chunks"
                + (f"  {_red(f'{progress.failed_chunks} failed')}"
                   if progress.failed_chunks else ""))
        print(line, end="", flush=True)
        if progress.done_chunks == progress.total_chunks:
            print()

    return callback



class P2PCLI:
    """Interactive REPL for a P2P file-sharing peer.
    """

    HELP = textwrap.dedent("""
    P2P File Sharing
    -----------------------------------------------------------
      search  <query>        Search peers for files
      download <# or hash>   Download from last search results
      list                   Show your shared files
      peers                  Show known peers
      add <path>             Share a file
      scan                   Re-scan shared directory
      clear                  Clear the screen
      help                   Show this message
      quit / exit            Quit
    """)

    def __init__(self, port, bootstrap_host, bootstrap_port,
                 shared_dir, download_dir, chunk_size, my_ip, index_path):
        """Initialise the peer's required components.

        :param port: TCP port this peer will listen on.
        :type port: int
        :param bootstrap_host: Hostname or IP of the bootstrap server.
        :type bootstrap_host: str
        :param bootstrap_port: Port of the bootstrap server.
        :type bootstrap_port: int
        :param shared_dir: Directory whose contents are shared with peers.
        :type shared_dir: str
        :param download_dir: Directory where downloaded files are saved.
        :type download_dir: str
        :param chunk_size: Size of each file chunk in bytes.
        :type chunk_size: int
        :param my_ip: IP to advertise.
        :type my_ip: str or None
        :param index_path: Path to the persistent file index JSON file.
        :type index_path: str
        """
        self.port  = port
        self._last_results = []

        self.registry = PeerRegistry(persist_path="peers.json")

        self.file_manager = FileManager(
            shared_dir=shared_dir,
            download_dir=download_dir,
            chunk_size=chunk_size,
            index_path=index_path,
        )

        self.server = PeerServer(
            port=port,
            registry=self.registry,
            file_manager=self.file_manager,
        )

        self.client = PeerClient(
            bootstrap_host=bootstrap_host,
            bootstrap_port=bootstrap_port,
            my_port=port,
            registry=self.registry,
            file_manager=self.file_manager,
            my_ip=my_ip,
            progress_callback=_make_progress_callback(),
        )


    def start(self):
        """Scan files, start the server, register with bootstrap, and print the banner.
        """
        print(_bold("\n  Starting P2P peer.\n"))

        print(f"  Scanning {self.file_manager.shared_dir} ...", end=" ", flush=True)
        n = self.file_manager.scan()
        print(_green(f"{n} file(s) indexed"))

        print(f"  Starting server on port {self.port}", end=" ", flush=True)
        self.server.start()
        print(_green("ok"))

        print("  Connecting to bootstrap.", end=" ", flush=True)
        ok = self.client.register_with_bootstrap()
        if ok:
            peer_count = self.registry.count()
            print(_green(f"ok  ({peer_count} peer(s) known)"))
        else:
            print(_yellow("bootstrap unreachable"))

        self.client.start_heartbeat(interval=30)

        threading.Thread(
            target=self._announce_background, daemon=True, name="startup-announce"
        ).start()

        print(_bold(f"\n  Sharing:   {self.file_manager.shared_dir}"))
        print(_bold(f"  Downloads: {self.file_manager.download_dir}"))
        print(f"\n  Type {_cyan('help')} for available commands.\n")

    def _announce_background(self):
        """Announce this peer to known peers after a short delay.
        """
        time.sleep(0.5)   # let startup messages print first
        self.client.announce_to_peers()

    def stop(self):
        """Stop the heartbeat and server, then print a goodbye message."""
        print("\n  Shutting down")
        self.client.stop_heartbeat()
        self.server.stop()
        print("  Goodbye.\n")


    def run(self):
        """Start the peer and enter the command REPL.
        """
        self.start()
        while True:
            try:
                raw = input(_cyan("p2p> ")).strip()
            except (EOFError, KeyboardInterrupt):
                self.stop()
                break

            if not raw:
                continue

            parts   = raw.split(None, 1)
            command = parts[0].lower()
            args    = parts[1] if len(parts) > 1 else ""

            try:
                if command in ("quit", "exit", "q"):
                    self.stop()
                    break
                elif command == "help":
                    self._cmd_help()
                elif command == "clear":
                    os.system("clear" if os.name != "nt" else "cls")
                elif command == "search":
                    self._cmd_search(args)
                elif command == "download":
                    self._cmd_download(args)
                elif command == "list":
                    self._cmd_list()
                elif command == "peers":
                    self._cmd_peers()
                elif command == "add":
                    self._cmd_add(args)
                elif command == "scan":
                    self._cmd_scan()
                else:
                    print(f"  Unknown command: {_yellow(command)}  (type 'help')")
            except Exception as e:
                print(_red(f"  Error: {e}"))
                log.exception(f"Command '{command}' raised an exception")


    def _cmd_help(self):
        """Print the :attr:`HELP` string."""
        print(self.HELP)
 
    def _cmd_search(self, query):
        """Search all known peers for files matching *query* and display results.

        Results are stored in :attr:`_last_results` so that
        :meth:`_cmd_download` can reference them by index.

        :param query: Search string to broadcast to peers.
        :type query: str
        """
        if not query:
            print(_yellow("  Usage: search <query>"))
            return
 
        peers = self.registry.get_all()
        if not peers:
            print(_yellow("  No peers known yet. Try 'peers' to check your registry."))
            return
 
        print(f"\n  Searching {len(peers)} peer(s) for {_cyan(repr(query))} ...\n")
        results = self.client.search(query)
        self._last_results = results
 
        if not results:
            print(_yellow("  No results found.\n"))
            return
 
        print(_hr())
        print(f"  {'#':<4}  {'File':<30}  {'Size':>8}  {'Chunks':>6}  {'Hash':<18}  Peer")
        print(_hr())
        for i, r in enumerate(results):
            name = r.name if len(r.name) <= 30 else r.name[:27] + "..."
            print(
                f"  {_bold(str(i+1)):<4}  {name:<30}  "
                f"{_fmt_size(r.size):>8}  {r.chunk_count:>6}  "
                f"{_dim(r.file_hash[:16] + '...'):<18}  "
                f"{_dim(f'{r.ip}:{r.port}')}"
            )
        print(_hr())
        print(f"  {len(results)} result(s).  "
              f"Use {_cyan('download <#>')} to download.\n")
 
    def _cmd_download(self, arg):
        """Download a file from the last search results.

        *arg* may be a result number (1 based!) or a file-hash prefix.
        If multiple peers share the same hash they are used as fallbacks.

        :param arg: Result index or hash prefix.
        :type arg: str
        """
        if not arg:
            print(_yellow("  Usage: download <result #>  or  download <file_hash>"))
            return
 
        result = None
 
        if arg.isdigit():
            idx = int(arg) - 1
            if not self._last_results:
                print(_yellow("  No search results yet. Run a search first."))
                return
            if idx < 0 or idx >= len(self._last_results):
                print(_red(f"  No result #{arg}. "
                           f"Last search had {len(self._last_results)} result(s)."))
                return
            result = self._last_results[idx]
        else:
            matches = [r for r in self._last_results if r.file_hash.startswith(arg)]
            if not matches:
                print(_red(f"  No result with hash starting '{arg}' in last search."))
                return
            if len(matches) > 1:
                print(_yellow(f"  Ambiguous hash prefix, there are {len(matches)} matches. "
                              f"Be more specific."))
                return
            result = matches[0]
 
        extra = [
            r for r in self._last_results
            if r.file_hash == result.file_hash and
               (r.ip != result.ip or r.port != result.port)
        ]
        if extra:
            print(_dim(f"  ({len(extra)} extra peer(s) available as fallback)"))
 
        print(f"\n  Downloading {_bold(result.name)}  "
              f"({_fmt_size(result.size)}, {result.chunk_count} chunks)\n")
 
        dest = self.client.download(
            result,
            dest_dir=str(self.file_manager.download_dir),
            extra_peers=[{"ip": r.ip, "port": r.port} for r in extra],
        )
 
        if dest:
            print(_green(f"\n  [ok] Saved to {dest}\n"))
        else:
            print(_red("\n  [fail] Download failed. Check log for details.\n"))
 
    def _cmd_list(self):
        """Print a table of all locally shared files."""
        files = self.file_manager.list_files()
        if not files:
            print(_yellow(f"\n  No files indexed yet. "
                          f"Drop files into '{self.file_manager.shared_dir}' "
                          f"and run 'scan'.\n"))
            return
 
        print()
        print(_hr())
        print(f"  {'File':<40}  {'Size':>8}  {'Chunks':>6}  Hash")
        print(_hr())
        for f in sorted(files, key=lambda x: x["name"].lower()):
            name = f["name"] if len(f["name"]) <= 40 else f["name"][:37] + "..."
            print(
                f"  {name:<40}  {_fmt_size(f['size']):>8}  "
                f"{f['chunk_count']:>6}  {_dim(f['hash'][:16] + '...')}"
            )
        print(_hr())
        print(f"  {len(files)} file(s) shared from "
              f"{_cyan(str(self.file_manager.shared_dir))}\n")
 
    def _cmd_peers(self):
        """Print a table of all known peers, indicating which are verified."""
        peers = self.registry.get_all()
        verified = self.registry.get_verified()
        verified_set = {(p["ip"], p["port"]) for p in verified}
 
        if not peers:
            print(_yellow("\n  No peers known yet.\n"))
            return
 
        print()
        print(_hr())
        print(f"  {'Address':<28}  Status")
        print(_hr())
        for p in peers:
            addr   = f"{p['ip']}:{p['port']}"
            status = (_green("verified") if (p["ip"], p["port"]) in verified_set
                      else _yellow("unverified"))
            print(f"  {addr:<28}  {status}")
        print(_hr())
        print(f"  {len(peers)} peer(s)  ({len(verified)} verified)\n")
 
    def _cmd_add(self, path):
        """Add a single file to the shared index.

        :param path: Filesystem path to the file.
        :type path: str
        """
        if not path:
            print(_yellow("  Usage: add <path>"))
            return
        path = path.strip().strip('"').strip("'")
        if not os.path.isfile(path):
            print(_red(f"  File not found: {path}"))
            return
        entry = self.file_manager.add_file(path)
        if entry:
            print(_green(f"  [ok] Added '{entry['name']}'  "
                         f"({_fmt_size(entry['size'])}, "
                         f"{entry['chunk_count']} chunks)\n"))
        else:
            print(_red("  Failed to add file. Check peer.log.\n"))
 
    def _cmd_scan(self):
        """Scan the shared directory and print how many new files were indexed."""
        print("  Scanning...", end=" ", flush=True)
        n = self.file_manager.scan()
        print(_green(f"{n} new file(s) indexed  (total: {self.file_manager.count()})\n"))
 


def _parse_args():
    """Parse command-line arguments.

    :returns: Parsed arguments.
    :rtype: argparse.Namespace
    """
    p = argparse.ArgumentParser(
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--port",type=int, default=5001)
    p.add_argument("--bootstrap-host",default="127.0.0.1")
    p.add_argument("--bootstrap-port", type=int, default=6000)
    p.add_argument("--shared-dir",default="shared")
    p.add_argument("--download-dir", default="downloads")
    p.add_argument("--chunk-size",type=int, default=512 * 1024)
    p.add_argument("--ip",default=None)
    p.add_argument("--index-path",default="file_index.json")
    p.add_argument("--log-file", default="peer.log")
    p.add_argument("--verbose", "-v",action="store_true")
    return p.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    _setup_logging(args.verbose, args.log_file)

    cli = P2PCLI(
        port=args.port,
        bootstrap_host=args.bootstrap_host,
        bootstrap_port=args.bootstrap_port,
        shared_dir=args.shared_dir,
        download_dir=args.download_dir,
        chunk_size=args.chunk_size,
        my_ip=args.ip,
        index_path=args.index_path,
    )
    cli.run()