module Client.SocketHelper.ArsdThreadSocket;

public import vibe.http.common : HTTPMethod;
public import std.string;
import std.stdio : writeln;
import arsd.http2;
import core.thread;     // For Thread
import core.sync; 
import core.thread : Thread;
public import Client.SocketHelper.WebSocketHelper;
import std.concurrency;
import Currencies.CurrencyIniter;
import vibe.core.concurrency;
import std.conv : to;

class ArsdThreadSocket : WebSocketHelper
{
    shared Mutex mtx;
    shared bool* localLoopExited;
    shared bool* threadError;
    string[string] tradesExchangeMap;
    string[string] depthExchangeMap;
    string userList;
    WebSocket[string] arsdWebSocketMap;

    this()
    {
        threadError = new shared bool(false);
        localLoopExited = new shared bool(false);
        mtx = new shared Mutex ;
    }

    void Close()
    {
        *localLoopExited = true;
    }

    size_t GetMemorySize()
    {
        return 0;
    }
    
    void Start()
    {
        writeln("Starting event loop");
        WebSocket.eventLoop(localLoopExited);
    }

    void Connect(string exchangepair, WebSocketType socketType)
    {
        writeln("That will be created in this thread: ",  exchangepair, "Socket type: ", socketType);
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
            socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@depth20";
            Handle(socketName, exchangepair, WebSocketType.Depth);   
            socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@aggTrade";
            Handle(socketName, exchangepair, WebSocketType.Trade);   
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
        string uniqueName = exchangePair;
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
        writeln("Web socket ", websocketName, " will be loaded ");
        
        auto arsdWebSocket = new WebSocket(Uri(websocketName));
        
        arsdWebSocket.onclose = () {
            writeln("Web socket, ", websocketName, " is closed ");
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
                    Collect(message, exchangeName, socketType);
                }
                catch (std.json.JSONException e)
                {
                    writeln("Socket Exception was caught while making the binance private call: ", message);
                }
                catch ( std.utf.UTFException e)
                {
                    writeln("Socket UTF Exception was caught while keeping the socket alive: ", message);
                }
        };
        try 
        {
            arsdWebSocket.connect();
            string uniqueName = exchangeName ~ to!string(socketType);
            arsdWebSocketMap[uniqueName] = arsdWebSocket;
        }
        catch ( Exception e)
        {
            writeln(" Exception ", e );
        }
        return true;
    }

    void Collect(in char[] message, string exchangePair, WebSocketType socketType)
    {
        if(socketType == WebSocketType.Depth)
        {
            depthExchangeMap[exchangePair] = message.idup;

        }
        else if(socketType == WebSocketType.Trade)
        {
            auto existingValue = exchangePair in tradesExchangeMap ? &tradesExchangeMap[exchangePair] : null;
            if (existingValue !is null)
            {
                if (existingValue.length > 0)
                {
                    *existingValue ~= ";";
                }
                *existingValue ~= message.idup;
            }
            else 
            {
                tradesExchangeMap[exchangePair] = message.idup;
            }
        }
        else 
        {
            if (userList.length > 0)
                userList ~= ";";
            userList ~= message.idup;
        }
    }

    bool IsError()
    {
        return *threadError;
    }
    //Future!bool websocketFuture;
}
