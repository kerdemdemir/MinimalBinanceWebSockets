module Client.SocketHelper.VibeSocket;

public import vibe.http.common : HTTPMethod;
public import std.string;
import std.stdio : writeln;
import core.thread : Thread;
public import Client.SocketHelper.WebSocketHelper;
import vibe.inet.url;
import vibe.http.websockets;

class VibeSocket : WebSocketHelper
{
    this()
    {
    }

    void Close()
    {
        while(webSocket && webSocket.connected() && webSocket.dataAvailableForRead())
        {
            webSocket.receiveText;
            webSocket.close();
        }
    }

    size_t GetMemorySize()
    {
        return 0;
    }

    void Start()
    {
        
    }

    void Connect(string exchangepair, WebSocketType socketType)
    {
        writeln("That will be created in this thread: ",  exchangepair, "Socket type: ", socketType);
        string socketName;
        if ( socketType == WebSocketType.User)
        {
            socketName =  "wss://stream.binance.com:9443/ws/" ~ exchangepair;
        }
        else if ( socketType == WebSocketType.Depth) 
        {
            socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@depth20";
        }
        else 
        {
            socketName = "wss://stream.binance.com:9443/ws/" ~ exchangepair ~ "@aggTrade";
        }
        webSocket  = connectWebSocket(URL(socketName));
    }   

    string Recieve(string exchangepair, WebSocketType socketType)
    {
        string[] list;
        while(webSocket && webSocket.connected() && webSocket.dataAvailableForRead())
        {
            list ~= webSocket.receiveText;
        }
        if(list.empty)
            return "";

        return socketType == WebSocketType.Depth ? list[$-1] : list.join(";");
    }

    bool IsError()
    {
        return webSocket.closeCode() != 0;
    }
    WebSocket webSocket;
}

