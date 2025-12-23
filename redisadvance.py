import time
import json
import threading
import socket

class RedisClone:
    def __init__(self):
        self.data = {}
        self.expirations = {}
        self.transaction = None  # list of queued commands in transaction or None
        self.watched_keys = set()
        self.key_versions = {}  # to detect changes on keys for WATCH
        self.aof_filename = "appendonly.aof"
        self.aof_lock = threading.Lock()
        self.load()

    # --- Internal Helpers ---

    def _check_expired(self, key):
        if key in self.expirations and time.time() > self.expirations[key]:
            self._delete_key(key)

    def _delete_key(self, key):
        self.data.pop(key, None)
        self.expirations.pop(key, None)
        self.key_versions.pop(key, None)

    def _increase_key_version(self, key):
        self.key_versions[key] = self.key_versions.get(key, 0) + 1

    def _is_key_changed(self, key, version):
        return self.key_versions.get(key, 0) != version

    def _write_aof(self, command_list):
        # Append commands to AOF file atomically
        with self.aof_lock:
            with open(self.aof_filename, "a") as f:
                for cmd in command_list:
                    line = json.dumps(cmd)
                    f.write(line + "\n")

    # --- Persistence ---

    def load(self):
        # Load from Append Only File
        try:
            with open(self.aof_filename, "r") as f:
                for line in f:
                    cmd = json.loads(line.strip())
                    if not cmd:
                        continue
                    method_name = cmd[0]
                    args = cmd[1:]
                    # Avoid persistence recursion by disabling aof during replay
                    self._execute_no_aof(method_name, args)
            return "OK"
        except FileNotFoundError:
            return "(No persistence file)"

    def save_snapshot(self, filename="dump.rdb"):
        # Save snapshot (legacy JSON dump)
        with open(filename, 'w') as f:
            dump = {
                'data': self.data,
                'expirations': {k: v for k, v in self.expirations.items() if v > time.time()},
                'key_versions': self.key_versions
            }
            json.dump(dump, f)
        return "OK"

    def load_snapshot(self, filename="dump.rdb"):
        try:
            with open(filename, 'r') as f:
                dump = json.load(f)
                self.data = dump.get('data', {})
                self.expirations = {k: v for k, v in dump.get('expirations', {}).items() if v > time.time()}
                self.key_versions = dump.get('key_versions', {})
            return "OK"
        except FileNotFoundError:
            return "(No snapshot file)"

    # --- Command Execution Helpers ---

    def _execute_no_aof(self, method_name, args):
        # Call method bypassing aof write
        if method_name in ["exec", "multi", "discard", "load", "load_snapshot", "save_snapshot"]:
            # These commands do not get replicated or can't be replayed meaningfully
            return
        method = getattr(self, method_name, None)
        if not callable(method):
            return
        # Disable aof temporarily
        _aof_backup = getattr(self, "_disable_aof", False)
        self._disable_aof = True
        try:
            method(*args)
        except Exception:
            pass
        finally:
            self._disable_aof = _aof_backup

    def _execute_command(self, method_name, args):
        # Used by network handler and interactive commands
        method = getattr(self, method_name.lower(), None)
        if not method:
            return f"ERR unknown command '{method_name}'"
        result = method(*args)
        # Only log to AOF if not in transaction and aof not disabled
        if getattr(self, "_disable_aof", False):
            return result
        if self.transaction is None and method_name.upper() not in {"GET", "TTL", "SAVE", "LOAD", "LOAD_SNAPSHOT"}:
            # Log command
            self._write_aof([ [method_name] + list(args) ])
        return result

    # --- Core commands ---

    def set(self, key, value):
        if self.transaction is not None:
            self.transaction.append(('set', key, value))
            return "QUEUED"

        self._check_expired(key)
        self.data[key] = value
        self._increase_key_version(key)
        return "OK"

    def get(self, key):
        if self.transaction is not None:
            self.transaction.append(('get', key))
            return "QUEUED"

        self._check_expired(key)
        return self.data.get(key, "(nil)")

    def delete(self, *keys):
        if self.transaction is not None:
            self.transaction.append(('delete',) + keys)
            return "QUEUED"
        count = 0
        for key in keys:
            self._check_expired(key)
            if key in self.data:
                self._delete_key(key)
                count += 1
        return count

    def expire(self, key, seconds):
        if self.transaction is not None:
            self.transaction.append(('expire', key, seconds))
            return "QUEUED"
        self._check_expired(key)
        if key in self.data:
            self.expirations[key] = time.time() + float(seconds)
            self._increase_key_version(key)
            return 1
        return 0

    def ttl(self, key):
        if self.transaction is not None:
            self.transaction.append(('ttl', key))
            return "QUEUED"
        self._check_expired(key)
        if key not in self.data:
            return -2
        if key in self.expirations:
            remain = int(self.expirations[key] - time.time())
            return remain if remain > 0 else -2
        return -1

    def save(self):
        return self.save_snapshot()

    def load_snapshot(self):
        return self.load_snapshot()

    # --- Transactions and WATCH ---

    def multi(self):
        if self.transaction is not None:
            return "ERR MULTI calls cannot be nested"
        self.transaction = []
        self._watched_versions = {k: self.key_versions.get(k, 0) for k in self.watched_keys}
        return "OK"

    def exec(self):
        if self.transaction is None:
            return "ERR EXEC without MULTI"
        # Check watched keys for changes
        for key, ver in self._watched_versions.items():
            if self._is_key_changed(key, ver):
                self.transaction = None
                self.watched_keys.clear()
                return ["EXECABORT: Watched key changed"]
        results = []
        commands = self.transaction
        self.transaction = None
        self.watched_keys.clear()

        for command in commands:
            cmd, *args = command
            # Run commands without adding to AOF individually in exec
            result = self._execute_no_aof_command(cmd, args)
            results.append(result)

        # Finally write all commands executed in exec to AOF atomically
        self._write_aof(commands)
        return results

    def discard(self):
        if self.transaction is None:
            return "ERR DISCARD without MULTI"
        self.transaction = None
        self.watched_keys.clear()
        return "OK"

    def watch(self, *keys):
        if self.transaction is not None:
            return "ERR WATCH inside MULTI not allowed"
        for key in keys:
            self.watched_keys.add(key)
        return "OK"

    def unwatch(self):
        self.watched_keys.clear()
        return "OK"

    def _execute_no_aof_command(self, cmd, args):
        # Temporarily disable AOF for exec
        _backup = getattr(self, "_disable_aof", False)
        self._disable_aof = True
        try:
            method = getattr(self, cmd, None)
            if method and callable(method):
                return method(*args)
            return f"ERR unknown command '{cmd}'"
        except Exception as e:
            return f"ERR {str(e)}"
        finally:
            self._disable_aof = _backup

    # --- Integer commands ---

    def incr(self, key):
        if self.transaction is not None:
            self.transaction.append(('incr', key))
            return "QUEUED"
        self._check_expired(key)
        val = self.data.get(key, "0")
        try:
            num = int(val)
        except ValueError:
            return "ERR value is not an integer"
        num += 1
        self.data[key] = str(num)
        self._increase_key_version(key)
        return num

    def decr(self, key):
        if self.transaction is not None:
            self.transaction.append(('decr', key))
            return "QUEUED"
        self._check_expired(key)
        val = self.data.get(key, "0")
        try:
            num = int(val)
        except ValueError:
            return "ERR value is not an integer"
        num -= 1
        self.data[key] = str(num)
        self._increase_key_version(key)
        return num

    # --- List commands ---

    def lpush(self, key, value):
        if self.transaction is not None:
            self.transaction.append(('lpush', key, value))
            return "QUEUED"
        self._check_expired(key)
        if not isinstance(self.data.get(key, []), list):
            self.data[key] = []
        self.data.setdefault(key, []).insert(0, value)
        self._increase_key_version(key)
        return len(self.data[key])

    def rpush(self, key, value):
        if self.transaction is not None:
            self.transaction.append(('rpush', key, value))
            return "QUEUED"
        self._check_expired(key)
        if not isinstance(self.data.get(key, []), list):
            self.data[key] = []
        self.data.setdefault(key, []).append(value)
        self._increase_key_version(key)
        return len(self.data[key])

    def lpop(self, key):
        if self.transaction is not None:
            self.transaction.append(('lpop', key))
            return "QUEUED"
        self._check_expired(key)
        val = self.data.get(key)
        if not isinstance(val, list):
            return "ERR wrong type"
        if not val:
            return "(nil)"
        v = val.pop(0)
        self._increase_key_version(key)
        return v

    def rpop(self, key):
        if self.transaction is not None:
            self.transaction.append(('rpop', key))
            return "QUEUED"
        self._check_expired(key)
        val = self.data.get(key)
        if not isinstance(val, list):
            return "ERR wrong type"
        if not val:
            return "(nil)"
        v = val.pop()
        self._increase_key_version(key)
        return v

    # --- Set commands ---

    def sadd(self, key, *members):
        if self.transaction is not None:
            self.transaction.append(('sadd', key) + members)
            return "QUEUED"
        self._check_expired(key)
        if not isinstance(self.data.get(key, set()), set):
            self.data[key] = set()
        s = self.data.setdefault(key, set())
        added = 0
        for member in members:
            if member not in s:
                s.add(member)
                added += 1
        if added > 0:
            self._increase_key_version(key)
        return added

    def srem(self, key, *members):
        if self.transaction is not None:
            self.transaction.append(('srem', key) + members)
            return "QUEUED"
        self._check_expired(key)
        s = self.data.get(key)
        if not isinstance(s, set):
            return 0
        removed = 0
        for member in members:
            if member in s:
                s.remove(member)
                removed +=1
        if removed > 0:
            self._increase_key_version(key)
        return removed

    def smembers(self, key):
        if self.transaction is not None:
            self.transaction.append(('smembers', key))
            return "QUEUED"
        self._check_expired(key)
        s = self.data.get(key)
        if not isinstance(s, set):
            return "(nil)"
        return list(s)


# --- Networking TCP Server to accept clients ---

class RedisTCPServer:
    def __init__(self, host='127.0.0.1', port=6379):
        self.redis = RedisClone()
        self.host = host
        self.port = port
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.bind((self.host, self.port))
        self.sock.listen(5)
        print(f"RedisClone TCP server running on {self.host}:{self.port}")

    def client_handler(self, conn, addr):
        conn.sendall(b"Welcome to RedisClone!\n")
        try:
            while True:
                conn.sendall(b"> ")
                data = b""
                while not data.endswith(b"\n"):
                    chunk = conn.recv(1024)
                    if not chunk:
                        return
                    data += chunk
                
                line = data.decode().strip()
                if not line:
                    continue
                parts = line.split()
                cmd = parts[0].upper()
                args = parts[1:]
                if cmd == "QUIT":
                    conn.sendall(b"BYE\n")
                    break

                # Map TCP commands to RedisClone methods appropriately
                # Use _execute_command for automatic aof logging and transaction support
                result = self.redis._execute_command(cmd, args)
                if isinstance(result, list):
                    for item in result:
                        conn.sendall(f"{item}\n".encode())
                else:
                    conn.sendall(f"{result}\n".encode())

        except Exception as e:
            try:
                conn.sendall(f"Error: {e}\n".encode())
            except:
                pass
        finally:
            conn.close()

    def run(self):
        try:
            while True:
                conn, addr = self.sock.accept()
                print(f"Client connected from {addr}")
                client_thread = threading.Thread(target=self.client_handler, args=(conn, addr))
                client_thread.start()
        except KeyboardInterrupt:
            print("Server shutting down.")
            self.sock.close()

# --- Interactive CLI for quick testing (optional) ---

def interactive_cli():
    redis = RedisClone()
    print("RedisClone Interactive CLI. Type QUIT to exit.")
    while True:
        try:
            line = input("> ")
            if not line:
                continue
            parts = line.split()
            cmd = parts[0].upper()
            args = parts[1:]
            if cmd == "QUIT":
                redis.save()
                break
            result = redis._execute_command(cmd, args)
            if isinstance(result, list):
                for r in result:
                    print(r)
            else:
                print(result)
        except Exception as e:
            print(f"Error: {e}")

if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == 'server':
        server = RedisTCPServer()
        server.run()
    else:
        interactive_cli()
