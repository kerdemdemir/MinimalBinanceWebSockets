module Client.ClientHelper.ClientHelper;

public import vibe.http.common : HTTPMethod;
public import std.string;
import zmqd;
import std.json;
import std.process : Pid;
import std.stdio : writeln;
import arsd.http2;
import core.thread;     // For Thread
import std.datetime : SysTime, Clock, UTC;
import std.conv : to;
import core.sync; 
import core.thread : Thread;
import Client.SocketHelper.ArsdThreadSocket;
import Client.SocketHelper.ArsdPollingSocket;
import Client.SocketHelper.VibeSocket;
public import Client.SocketHelper.WebSocketHelper;
import std.random;


bool IsTreading = false;
bool IsArsd = true;
bool IsCppWebSocket = false; // Disabled - no CppWebSocket

struct KeySecretStruct
{
    string key;
    string secret;

    this(string apikey, string apisecret)
    {
        SetKeyAndSecret(apikey, apisecret);
    }

    void SetKeyAndSecret(string apikey, string apisecret)
    {
        this.key = apikey;
        this.secret = apisecret;
    }
}

enum TIMEOUT_SECONDS = 10;

class SocketData
{
    WebSocketHelper m_webSocket; 
    string m_exchangePair;
    Thread   m_worker;
    WebSocketType m_socketType;
    void delegate(ref JSONValue) callBackFoo;
    SysTime  m_lastThreadUpTime;
    int      randomThreadUpTimeInMins;
    bool     isThreading;

    this(string exchangepair, void delegate(ref JSONValue) foo, WebSocketType socketType, WebSocketHelper globalWebSocket)
    {
        import std.file : exists;
        auto rng = Random(unpredictableSeed);
        randomThreadUpTimeInMins = uniform(30, 120, rng);
        isThreading = IsTreading;
        this.callBackFoo = foo;
        m_socketType = socketType;
        m_exchangePair = exchangepair;
        if(globalWebSocket && socketType != WebSocketType.User)
            m_webSocket = globalWebSocket;
        else
        {
            isThreading = true;
            CreateWebSocketHelper(exchangepair, socketType);
        }
    }

    void CreateWebSocketHelper(string exchangepair, WebSocketType socketType)
    {
        if(isThreading)
        {
            // Always use ArsdThreadSocket since CppWebSocket is removed
            m_webSocket = new ArsdThreadSocket();
            m_worker = new Thread({
                m_webSocket.Connect(exchangepair, socketType); 
                m_webSocket.Start();
            });

            m_worker.start();
            m_lastThreadUpTime = Clock.currTime(UTC());
        }
        else {
            if (IsArsd)
                m_webSocket = new ArsdPollingSocket();
            else
                m_webSocket = new VibeSocket();
            
            m_webSocket.Connect(exchangepair, socketType);
        }
    }

    void Close()
    {
        writeln("Closing socket: ", m_socketType);
        m_webSocket.Close();
        if ( isThreading && m_worker.isRunning() )
            m_worker.join();
        writeln("Closed socket: ", m_socketType);
    }

    bool Recieve(CallBack)(WebSocketType socketType, CallBack callBackfunction)
    {
        string data;
        try 
        {
            if ( isThreading && m_worker.isRunning() )
            {
                if (m_webSocket.IsError())
                {
                    writeln("Socket error , closing", m_exchangePair);
                    Close();
                    return false;
                }
            }
            
            data = m_webSocket.Recieve(m_exchangePair, socketType);
            if (data.empty())
                return true;

            foreach(trade; data.split(";"))
            {
                if(trade.empty)
                    continue;
                auto json = parseJSON(trade); 
                if("data" in json)
                    callBackfunction(json["data"]);  
                else
                    callBackfunction(json);  
            }
        }
        catch (std.json.JSONException e)
        {
            writeln("Exception was caught while getting stuff from socket: ", socketType, " data: ", data, " exception:", e);
        }
        catch (std.utf.UTFException e)
        {
            writeln("UTF Exception was caught while keeping the socket alive: ", socketType, " dataa: ", data);
        }
        
        return true;    
    }
    
}
