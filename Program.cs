using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

// Backrooms Escaped room server. It introduces players by room code and passes messages between a host and
// their friends. It never looks inside game messages and stores nothing.
//
// Text messages are commands:
//   host 1 open|private     -> hosted CODE            list      -> rooms CODE:players CODE:players ...
//   join 1 CODE             -> joined ID              ping      -> pong
//   open / private  (host changes who can see the room)
//   the host also hears  +ID  and  -ID ; any problem is  error TEXT  followed by a close.
// Binary messages are game data:
//   host sends [to, except, data...] where to = 255 means every friend; a friend sends [data...].
//   the host receives [from, data...]; a friend receives [data...].

const string Version = "1";
const string Letters = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";   // nothing that looks like something else
const int MaxPlayers = 4, MaxMessage = 4200, MaxPeople = 500, MaxListed = 30, MessagesPerSecond = 250;

var rooms = new Dictionary<string, Room>();
var gate = new object();
int people = 0;

int port = int.TryParse(Environment.GetEnvironmentVariable("PORT"), out var p) ? p : 10000;
var listener = new TcpListener(args.Contains("--local") ? IPAddress.Loopback : IPAddress.Any, port);
listener.Start();
Console.WriteLine($"Listening on {port}");
while (true)
{
    var tcp = await listener.AcceptTcpClientAsync();
    _ = Task.Run(() => Serve(tcp));
}

async Task Serve(TcpClient tcp)
{
    if (Interlocked.Increment(ref people) > MaxPeople) { Interlocked.Decrement(ref people); tcp.Close(); return; }
    try
    {
        using (tcp)
        {
            tcp.NoDelay = true;
            var stream = tcp.GetStream();
            var head = await ReadHead(stream);
            if (head == null) return;
            var lines = head.Split("\r\n");
            var request = lines[0].Split(' ');
            string Header(string name) => lines.Skip(1).Where(l => l.StartsWith(name + ":", StringComparison.OrdinalIgnoreCase)).Select(l => l.Substring(name.Length + 1).Trim()).FirstOrDefault() ?? "";
            string key = Header("Sec-WebSocket-Key");
            bool upgrade = request.Length > 1 && request[0] == "GET" && request[1] == "/play" && key != "" && Header("Upgrade").Equals("websocket", StringComparison.OrdinalIgnoreCase);
            if (!upgrade)
            {
                bool home = request.Length > 1 && request[1] == "/";
                string text = home ? "Backrooms Escaped room server is running." : "Not found";
                await stream.WriteAsync(Encoding.ASCII.GetBytes($"HTTP/1.1 {(home ? "200 OK" : "404 Not Found")}\r\nContent-Type: text/plain\r\nContent-Length: {text.Length}\r\nConnection: close\r\n\r\n{(request[0] == "HEAD" ? "" : text)}"), CancellationToken.None);
                return;
            }
            string accept = Convert.ToBase64String(SHA1.HashData(Encoding.ASCII.GetBytes(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")));
            await stream.WriteAsync(Encoding.ASCII.GetBytes($"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"), CancellationToken.None);
            using var socket = WebSocket.CreateFromStream(stream, true, null, TimeSpan.FromSeconds(20));
            await Play(new Person(socket));
        }
    }
    catch (Exception e) when (e is IOException || e is SocketException || e is WebSocketException || e is OperationCanceledException || e is ObjectDisposedException) { }
    catch (Exception e) { Console.WriteLine("Unexpected: " + e); }
    finally { Interlocked.Decrement(ref people); }
}

async Task<string> ReadHead(NetworkStream stream)
{
    using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    var head = new List<byte>();
    var one = new byte[1];
    // Byte by byte so nothing after the headers is swallowed. Headers are tiny and read once per player.
    while (head.Count < 8192)
    {
        if (await stream.ReadAsync(one, limit.Token) == 0) return null;
        head.Add(one[0]);
        int n = head.Count;
        if (n >= 4 && head[n - 1] == '\n' && head[n - 2] == '\r' && head[n - 3] == '\n' && head[n - 4] == '\r') return Encoding.ASCII.GetString(head.ToArray());
    }
    return null;
}

async Task Play(Person me)
{
    var sending = SendAll(me);
    try
    {
        var buffer = new byte[MaxMessage];
        double allowance = MessagesPerSecond * 2; long last = Environment.TickCount64;
        while (me.Socket.State == WebSocketState.Open && !me.Gone.IsCancellationRequested)
        {
            int size = 0; ValueWebSocketReceiveResult got;
            using (var quiet = CancellationTokenSource.CreateLinkedTokenSource(me.Gone.Token))
            {
                quiet.CancelAfter(TimeSpan.FromSeconds(60));
                do
                {
                    if (size == buffer.Length) return;
                    got = await me.Socket.ReceiveAsync(buffer.AsMemory(size), quiet.Token);
                    size += got.Count;
                } while (!got.EndOfMessage);
            }
            if (got.MessageType == WebSocketMessageType.Close) return;

            long now = Environment.TickCount64;
            allowance = Math.Min(MessagesPerSecond * 2, allowance + (now - last) * MessagesPerSecond / 1000.0) - 1; last = now;
            if (allowance < 0) { me.Fail("Too many messages."); return; }

            if (got.MessageType == WebSocketMessageType.Binary) Relay(me, buffer.AsSpan(0, size));
            else
            {
                string error = Command(me, Encoding.UTF8.GetString(buffer, 0, size).Split(' '));
                if (error == null) continue;
                // Slows down anyone guessing codes.
                await Task.Delay(500);
                me.Fail(error);
                return;
            }
        }
    }
    finally
    {
        Leave(me);
        me.Outbox.Writer.TryComplete();
        await Task.WhenAny(sending, Task.Delay(2000));
        me.Gone.Cancel();
    }
}

async Task SendAll(Person me)
{
    try
    {
        await foreach (var (data, type) in me.Outbox.Reader.ReadAllAsync())
        {
            using var slow = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await me.Socket.SendAsync(data, type, true, slow.Token);
        }
        using var end = new CancellationTokenSource(TimeSpan.FromSeconds(1));
        await me.Socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", end.Token);
    }
    catch (Exception) { me.Gone.Cancel(); }
}

// Returns a problem to report, or null.
string Command(Person me, string[] words)
{
    lock (gate)
    {
        switch (words[0])
        {
            case "ping": me.Say("pong"); return null;
            case "list":
                me.Say("rooms" + string.Concat(rooms.Values.Where(r => r.Open && r.Friends.Count < MaxPlayers - 1).OrderByDescending(r => r.Friends.Count).Take(MaxListed).Select(r => $" {r.Code}:{r.Friends.Count + 1}")));
                return null;
            case "host" when words.Length == 3 && me.Room == null:
                if (words[1] != Version) return "Your game needs updating to play online.";
                string code;
                do code = string.Concat(Enumerable.Range(0, 5).Select(_ => Letters[RandomNumberGenerator.GetInt32(Letters.Length)])); while (rooms.ContainsKey(code));
                me.Room = rooms[code] = new Room { Code = code, Host = me, Open = words[2] == "open" };
                me.Say("hosted " + code);
                return null;
            case "join" when words.Length == 3 && me.Room == null:
                if (words[1] != Version) return "Your game needs updating to play online.";
                if (!rooms.TryGetValue(words[2].ToUpperInvariant(), out var room)) return "There is no game with that code.";
                byte id = 1;
                while (room.Friends.ContainsKey(id)) id++;
                if (id >= MaxPlayers) return "That game is full.";
                me.Room = room; me.Id = id; room.Friends[id] = me;
                me.Say("joined " + id);
                room.Host.Say("+" + id);
                return null;
            case "open" when me.Room?.Host == me: me.Room.Open = true; return null;
            case "private" when me.Room?.Host == me: me.Room.Open = false; return null;
            default: return "The server did not understand that.";
        }
    }
}

void Relay(Person me, ReadOnlySpan<byte> data)
{
    lock (gate)
    {
        var room = me.Room;
        if (room == null || data.Length < 1) return;
        if (room.Host != me)
        {
            var toHost = new byte[data.Length + 1];
            toHost[0] = me.Id; data.CopyTo(toHost.AsSpan(1));
            room.Host.Give(toHost);
            return;
        }
        if (data.Length < 3) return;
        byte to = data[0], except = data[1];
        var rest = data.Slice(2).ToArray();
        foreach (var f in room.Friends) if ((to == 255 || to == f.Key) && f.Key != except) f.Value.Give(rest);
    }
}

void Leave(Person me)
{
    lock (gate)
    {
        var room = me.Room;
        if (room == null) return;
        me.Room = null;
        if (room.Host == me)
        {
            rooms.Remove(room.Code);
            foreach (var f in room.Friends.Values) { f.Room = null; f.Fail("The host left the game."); }
        }
        else if (room.Friends.Remove(me.Id)) room.Host.Say("-" + me.Id);
    }
}

class Room
{
    public string Code;
    public Person Host;
    public bool Open;
    public readonly Dictionary<byte, Person> Friends = new Dictionary<byte, Person>();
}

class Person
{
    public readonly WebSocket Socket;
    public Room Room;
    public byte Id;
    public readonly CancellationTokenSource Gone = new CancellationTokenSource();
    public readonly Channel<(ReadOnlyMemory<byte> data, WebSocketMessageType type)> Outbox = Channel.CreateBounded<(ReadOnlyMemory<byte>, WebSocketMessageType)>(512);

    public Person(WebSocket socket) { Socket = socket; }

    public void Say(string text) => Put(Encoding.UTF8.GetBytes(text), WebSocketMessageType.Text);
    public void Give(byte[] data) => Put(data, WebSocketMessageType.Binary);
    void Put(byte[] data, WebSocketMessageType type)
    {
        // Someone too slow to keep up is dropped rather than holding everyone else back.
        if (!Outbox.Writer.TryWrite((data, type))) Gone.CancelAfter(1);
    }

    public void Fail(string why) { Say("error " + why); Outbox.Writer.TryComplete(); Gone.CancelAfter(2500); }
}
