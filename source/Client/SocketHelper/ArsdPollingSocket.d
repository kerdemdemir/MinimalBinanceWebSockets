module Client.SocketHelper.ArsdPollingSocket;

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

class ArsdPollingSocket : WebSocketHelper
{
    shared bool* localLoopExited;
    string[string] tradesExchangeMap;
    string[string] depthExchangeMap;
    string userList;
    WebSocket[string] arsdWebSocketMap;
    Future!bool connectSocketFuture;

    this()
    {
        localLoopExited = new shared bool(false);
    }

    void Close()
    {
        *localLoopExited = true;
    }

    void Start()
    {
    }

    size_t GetMemorySize()
    {
        return 0;
    }
    
    void Connect(string exchangepair, WebSocketType socketType)
    {
        connectSocketFuture = vibe.core.concurrency.async({
            ConnectImpl(exchangepair, socketType);
            return true;
        });
    }

    void ConnectImpl(string exchangepair, WebSocketType socketType)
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
        if (!connectSocketFuture.ready)
            return "";
        string uniqueName = exchangepair ~ to!string(socketType);
        auto arsdWebSocket = uniqueName in arsdWebSocketMap;
        if (arsdWebSocket is null)
            return "";
            
        checkagain:
        while(arsdWebSocket.isMessageBuffered()) {
            arsdWebSocket.waitForNextMessage();
        }

        if(arsdWebSocket.isDataPending()) {
            arsdWebSocket.lowLevelReceive();
            goto checkagain;
        }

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
            return userList;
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
            writeln("Web socket, ", websocketName, " had an error");
        };
        
        arsdWebSocket.onmessage = (in char[] message) {
                try
                {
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
        return false;
    }
    //Future!bool websocketFuture;
}
