module Client.SocketHelper.ArsdMultiThreadSocket;

public import std.string;
import std.stdio : writeln;
import arsd.http2;
import core.thread;     // For Thread
import core.sync; 
import core.thread : Thread;
public import Client.SocketHelper.WebSocketHelper;
import std.concurrency;
import Currencies.CurrencyIniter;
import std.concurrency;
import std.parallelism;
import core.thread;
import std.json;
import std.conv : to;

class ArsdMultiThreadSocket : WebSocketHelper
{
    shared Mutex mtx;
    shared bool* localLoopExited;
    shared bool* threadError;
    shared int*  initedCount;
    string[string] tradesExchangeMap;
    string[string] depthExchangeMap;
    string userList;
    WebSocket[string] arsdWebSocketMap;
    int m_ThreadCount;
    CurrencyInitiliazer m_initCurrencies;
    Thread[]   m_workerList;

    size_t GetMemorySize()
    {
        mtx.lock();
        scope(exit) mtx.unlock();
        size_t returnVal = 0;
        foreach( ref string rule; tradesExchangeMap.values)
            returnVal += rule.length;
        foreach( ref string rule; depthExchangeMap.values)
            returnVal += rule.length;
        returnVal += userList.length;   
        
        return returnVal; 
    }

    this(int threadCount, string[] names = null)
    {
        threadError = new shared bool(false);
        localLoopExited = new shared bool(false);
        initedCount = new shared int(0);
        mtx = new shared Mutex ;
        m_ThreadCount = threadCount;
        m_initCurrencies = new CurrencyInitiliazer(threadCount, names);
        InitCurrencies();
    }

    void AddCurrency(string name)
    {
        import core.atomic;

        auto captureFuction()
        {
            return (){
                writeln("New currency socket is being added");
                Connect(name, WebSocketType.All); 
                writeln("New currency connected, event loop is started total thread count: ", m_ThreadCount);
                WebSocket.eventLoop(localLoopExited);
            };
        }

        auto work = captureFuction();
        auto worker = new Thread({
            work();
        });
        worker.start();
        Thread.sleep(100.msecs);
        m_workerList ~= worker;
    }

    void InitCurrencies()
    {
        import core.atomic;

        auto captureFuction(int index)
        {
            return (){
                auto localIndex = index;
                string[] currentChunk = m_initCurrencies.ChunkedExchangePairNames(localIndex);
                writeln("Starting event loop thread index: ", localIndex, " pairs: ", currentChunk.join(";"));
                foreach (exchangeName; currentChunk)
                    Connect(exchangeName, WebSocketType.All); 
                atomicOp!"+="(*initedCount, 1);
                writeln("Connected, event loop is started thread index: ", *initedCount, " total thread count: ", m_ThreadCount);
                WebSocket.eventLoop(localLoopExited);
            };
        }

        for(int i = 0; i < m_ThreadCount; i++)
        {
            int localIndex = i;
            auto work = captureFuction(localIndex);
            auto worker = new Thread({
                work();
            });
            worker.start();
            Thread.sleep(100.msecs);
            m_workerList ~= worker;
        }
    }
    
    
    void Close()
    {
        *localLoopExited = true;
    }

    void Start()
    {
        writeln("Starting event loop");
        WebSocket.eventLoop(localLoopExited);
    }

    void Connect(string exchangepair, WebSocketType socketType)
    {
        //writeln("That will be created in this thread: ",  exchangepair, "Socket type: ", socketType);
        string socketName;
        if ( socketType == WebSocketType.User)
        {
            socketName =  "wss://stream.binance.com:9443/ws/" ~ exchangepair;
            Handle(socketName, exchangepair, socketType);    

        }
        else if ( socketType == WebSocketType.Depth) 
        {
            socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@depth20";
            Handle(socketName, exchangepair, socketType);    

        }
        else if(socketType == WebSocketType.Trade)
        {
            socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@aggTrade";
            Handle(socketName, exchangepair, socketType);    
        }
        else
        {
            //wss://stream.binance.com:443/stream?streams=btcusdt@aggTrade/btcusdt@depth20
            socketName = "wss://stream.binance.com:443/stream?streams=" ~ exchangepair ~ "@aggTrade/" ~ exchangepair ~ "@depth20"; 
            Handle(socketName, exchangepair, WebSocketType.All);  

            //socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@depth20";
            //Handle(socketName, exchangepair, WebSocketType.Depth);   
            //socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@aggTrade";
            //Handle(socketName, exchangepair, WebSocketType.Trade);   
        }
    }

    string Recieve(string exchangepair, WebSocketType socketType)
    {
        mtx.lock();
        scope(exit) mtx.unlock();
        return ProcessAndReturn(exchangepair, socketType);
    }

    string ProcessAndReturn(string exchangePair, WebSocketType socketType)
    {
        string uniqueName = exchangePair ~ socketType;
        if(socketType == WebSocketType.Trade)
        {
            if (uniqueName in tradesExchangeMap)
            {
                string returnVal = tradesExchangeMap[uniqueName];
                tradesExchangeMap[uniqueName] = "";
                return returnVal;
            }
            return "";
        }
        else if(socketType == WebSocketType.Depth)
        {
            if (uniqueName in depthExchangeMap)
            {
                string returnVal = depthExchangeMap[uniqueName];
                depthExchangeMap[uniqueName] = "";
                return returnVal;
            }
            return "";
        }
        else 
        {
            string returnVal = userList;
            userList = "";
            return returnVal;
        }
    }

    bool Handle(string websocketName, string exchangeName, WebSocketType socketType )
    {
        //writeln("Web socket ", websocketName, " will be loaded ");
        
        auto arsdWebSocket = new WebSocket(Uri(websocketName));
        
        arsdWebSocket.onclose = () {
            writeln("Web socket, ", websocketName, " is closed ");
        };

        arsdWebSocket.onopen = () {
            writeln("Web socket, ", websocketName, " is opened ");
        };


        arsdWebSocket.onerror = () {
            *threadError = true; 
            writeln("Web socket, ", websocketName, " had an error");
        };
        
        arsdWebSocket.onmessage = (in char[] message) {
                try
                {
                    mtx.lock();
                    scope(exit) mtx.unlock();
                    //writeln(exchangeName, " ", socketType, " ", message);
                    Collect(message, exchangeName, socketType);
                }
                catch (std.json.JSONException e)
                {
                    writeln("Socket Exception was caught while reading the arsd multithreaded socket: ", message);
                }
                catch ( std.utf.UTFException e)
                {
                    writeln("Socket UTF Exception was caught while reading the arsd multithreaded socket: ", message);
                }
        };

        int maxRetries = 5;
        int retryCount = 0;

        while (retryCount < maxRetries) {
            try {
                arsdWebSocket.connect();
                string uniqueName = exchangeName ~ to!string(socketType);
                arsdWebSocketMap[uniqueName] = arsdWebSocket;
                break; // Exit the loop on success
            }
            catch (Exception e) {
                writeln("Exception: ", e, " ExchangeName: ", exchangeName ~ to!string(socketType));
                retryCount++;
                if (retryCount >= maxRetries) {
                    writeln("Max retries reached. Aborting.");
                    break;
                }
                Thread.sleep(1.seconds);
            }
        }
        return true;
    }

    void Collect(in char[] message, string exchangePair, WebSocketType socketType)
    {
        string messageToCopy;
        messageToCopy = message.idup;
        if(socketType == WebSocketType.All)
        {
            if (messageToCopy.indexOf("depth20") != -1)
                socketType = WebSocketType.Depth;
            else
                socketType = WebSocketType.Trade;
        }

        auto uniqueName = exchangePair ~ socketType;

        if(socketType == WebSocketType.Depth)
        {
            depthExchangeMap[uniqueName] = messageToCopy;

        }
        else if(socketType == WebSocketType.Trade)
        {
            auto existingValue = uniqueName in tradesExchangeMap;
            if (existingValue !is null)
            {
                if ((*existingValue).length > 0)
                {
                    *existingValue ~= ";";
                }
                *existingValue ~= messageToCopy;
                // Use length instead of expensive count() - much faster!
                if((*existingValue).length > 100000) // ~100KB limit instead of counting separators
                {
                    writeln("Trade message is too long, clearing it: ", uniqueName);
                    tradesExchangeMap[uniqueName] = "";
                }
            }
            else 
            {
                tradesExchangeMap[uniqueName] = messageToCopy;
            }
        }
        else 
        {
            if (userList.length > 0)
                userList ~= ";";
            userList ~= messageToCopy.idup;
        }
    }

    bool IsError()
    {
        return *threadError;
    }
    //Future!bool websocketFuture;
}
