import time
import json

class RedisClone:
    def __init__(self):
        self.data = {}
        self.expirations = {}
        self.transaction = None  # List of queued commands or None

    def _check_expired(self, key):
        if key in self.expirations and time.time() > self.expirations[key]:
            del self.data[key]
            del self.expirations[key]

    def set(self, key, value):
        if self.transaction is not None:
            self.transaction.append(('set', key, value))
            return "QUEUED"
        self.data[key] = value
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
                del self.data[key]
                if key in self.expirations:
                    del self.expirations[key]
                count += 1
        return count

    def expire(self, key, seconds):
        if self.transaction is not None:
            self.transaction.append(('expire', key, seconds))
            return "QUEUED"
        self._check_expired(key)
        if key in self.data:
            self.expirations[key] = time.time() + float(seconds)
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
            remaining = self.expirations[key] - time.time()
            if remaining > 0:
                return int(remaining)
            else:
                # expired cleanup
                del self.data[key]
                del self.expirations[key]
                return -2
        return -1

    def save(self, filename="dump.rdb"):
        with open(filename, 'w') as f:
            data = {
                'data': self.data,
                'expirations': {k: v for k, v in self.expirations.items() if v > time.time()}
            }
            json.dump(data, f)
        return "OK"

    def load(self, filename="dump.rdb"):
        try:
            with open(filename, 'r') as f:
                data = json.load(f)
                self.data = data['data']
                self.expirations = {k: v for k, v in data['expirations'].items() if v > time.time()}
            return "OK"
        except FileNotFoundError:
            return "(No save file)"

    # Transaction commands

    def multi(self):
        if self.transaction is not None:
            return "ERR MULTI calls cannot be nested"
        self.transaction = []
        return "OK"

    def exec(self):
        if self.transaction is None:
            return "ERR EXEC without MULTI"
        results = []
        commands = self.transaction
        self.transaction = None  # Temporarily disable queuing for execution
        for command in commands:
            cmd = command[0]
            args = command[1:]
            if hasattr(self, cmd):
                try:
                    results.append(getattr(self, cmd)(*args))
                except Exception as e:
                    results.append(f"Error: {str(e)}")
            else:
                results.append(f"ERR unknown command '{cmd}'")
        return results

    def discard(self):
        if self.transaction is None:
            return "ERR DISCARD without MULTI"
        self.transaction = None
        return "OK"

    # Integer commands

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
        return num

    # List commands

    def lpush(self, key, value):
        if self.transaction is not None:
            self.transaction.append(('lpush', key, value))
            return "QUEUED"
        self._check_expired(key)
        if key not in self.data or not isinstance(self.data[key], list):
            self.data[key] = []
        self.data[key].insert(0, value)
        return len(self.data[key])

    def rpush(self, key, value):
        if self.transaction is not None:
            self.transaction.append(('rpush', key, value))
            return "QUEUED"
        self._check_expired(key)
        if key not in self.data or not isinstance(self.data[key], list):
            self.data[key] = []
        self.data[key].append(value)
        return len(self.data[key])

    def lpop(self, key):
        if self.transaction is not None:
            self.transaction.append(('lpop', key))
            return "QUEUED"
        self._check_expired(key)
        if key not in self.data or not self.data[key]:
            return "(nil)"
        if not isinstance(self.data[key], list):
            return "ERR wrong type"
        return self.data[key].pop(0)

    def rpop(self, key):
        if self.transaction is not None:
            self.transaction.append(('rpop', key))
            return "QUEUED"
        self._check_expired(key)
        if key not in self.data or not self.data[key]:
            return "(nil)"
        if not isinstance(self.data[key], list):
            return "ERR wrong type"
        return self.data[key].pop()

redis = RedisClone()

def print_results(results):
    if isinstance(results, list):
        for res in results:
            print(res)
    else:
        print(results)

if __name__ == "__main__":
    redis.load()  # Load existing data

    while True:
        try:
            line = input("> ").strip()
            if not line:
                continue
            parts = line.split()
            cmd = parts[0].upper()
            args = parts[1:]

            if cmd == "SET":
                if len(args) < 2:
                    print("Error: SET requires 2 arguments")
                    continue
                print(redis.set(args[0], args[1]))

            elif cmd == "GET":
                if len(args) < 1:
                    print("Error: GET requires 1 argument")
                    continue
                print(redis.get(args[0]))

            elif cmd == "DEL":
                if len(args) < 1:
                    print("Error: DEL requires at least 1 argument")
                    continue
                print(redis.delete(*args))

            elif cmd == "EXPIRE":
                if len(args) < 2:
                    print("Error: EXPIRE requires 2 arguments")
                    continue
                print(redis.expire(args[0], args[1]))

            elif cmd == "TTL":
                if len(args) < 1:
                    print("Error: TTL requires 1 argument")
                    continue
                print(redis.ttl(args[0]))

            elif cmd == "SAVE":
                print(redis.save())

            elif cmd == "LOAD":
                print(redis.load())

            elif cmd == "MULTI":
                print(redis.multi())

            elif cmd == "EXEC":
                results = redis.exec()
                print_results(results)

            elif cmd == "DISCARD":
                print(redis.discard())

            elif cmd == "INCR":
                if len(args) < 1:
                    print("Error: INCR requires 1 argument")
                    continue
                print(redis.incr(args[0]))

            elif cmd == "DECR":
                if len(args) < 1:
                    print("Error: DECR requires 1 argument")
                    continue
                print(redis.decr(args[0]))

            elif cmd == "LPUSH":
                if len(args) < 2:
                    print("Error: LPUSH requires 2 arguments")
                    continue
                print(redis.lpush(args[0], args[1]))

            elif cmd == "RPUSH":
                if len(args) < 2:
                    print("Error: RPUSH requires 2 arguments")
                    continue
                print(redis.rpush(args[0], args[1]))

            elif cmd == "LPOP":
                if len(args) < 1:
                    print("Error: LPOP requires 1 argument")
                    continue
                print(redis.lpop(args[0]))

            elif cmd == "RPOP":
                if len(args) < 1:
                    print("Error: RPOP requires 1 argument")
                    continue
                print(redis.rpop(args[0]))

            elif cmd == "QUIT":
                redis.save()
                break

            else:
                print(f"Unknown command: {cmd}")

            # Clean expired keys on each command cycle
            for key in list(redis.expirations.keys()):
                if redis.expirations[key] <= time.time():
                    if key in redis.data:
                        del redis.data[key]
                    del redis.expirations[key]

        except Exception as e:
            print(f"Error: {str(e)}")
