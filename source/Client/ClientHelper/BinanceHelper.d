module Client.ClientHelper.BinanceHelper;

public import Client.ClientHelper.ClientHelper;
public import std.container : DList;
public import std.json;

import std.digest.hmac;
import std.datetime;
import std.digest.sha;
import std.stdio;
import std.typecons;
import std.uni : toLower;
import zmqd;
import std.process : Pid;
import std.exception : collectException;
import Client.SocketHelper.ArsdMultiThreadSocket;
import std.conv : to;
import core.thread;
import arsd.http2;

class BinanceHelper
{
    KeySecretStruct keySecret;
    ArsdMultiThreadSocket globalSocketHandler = null;
    HttpClient client;

    void InitGlobalSocketHandler(int threadCount, string[] names = null)
    {
        globalSocketHandler = new ArsdMultiThreadSocket(threadCount, names);
    }

    this()
    {
        client = new HttpClient();
    }

    bool PublicCall(string url, ref JSONValue result, HTTPMethod method = HTTPMethod.GET)
    {
        import std.stdio : writeln;				
        string fullUrl = "https://api.binance.com/api/v1/" ~ url;
        HttpResponse response; 
        try
        {
            auto request = client.request(Uri(fullUrl));
            response = request.waitForCompletion();
            if (response.code == 429)
            {
                writeln("Too many requests will sleep for 60 seconds ");
                Thread.sleep(60.seconds);
            }
            result = parseJSON(response.contentText);
        }
        catch (std.json.JSONException e)
        {
            writeln("Exception was caught while making the public binance call: ", fullUrl, " ", response.contentText);
            return false;
        }
        catch (core.exception.InvalidMemoryOperationError e)
        {
            //writeln("Hi catch:", e, " ", fullUrl, " ", response.contentText);
            return false;
        }

        scope (failure)
        {
            writeln("Exception was caught while public data: ", url);
            return false;
        }
        return true;
    }

    bool PrivateCall(string paramUrl, string quaryStr, ref JSONValue result, HTTPMethod method)
    {
        import std.conv : to;
        import vibe.http.client;
        import vibe.stream.operations : readAllUTF8;
        import vibe.core.core : sleep;
        import vibe.core.core;
        import vibe.core.concurrency;

        auto systime = Clock.currTime(UTC());
        string time = (systime.toUnixTime() * 1000).to!string;
        
        string url = "https://api.binance.com/api/v3/" ~ paramUrl ~ "?";

        try
        {
            char[] quary = quaryStr.dup;
            quary ~= ("&timestamp=" ~ time ~ "&recvWindow=50000").dup;

            string generatedHmacStr = quary.representation.hmac!SHA256(
                    keySecret.secret.representation).toHexString!(LetterCase.lower).dup;

            quary ~= "&signature=";
            quary ~= generatedHmacStr.dup;
            url ~= quary;
            auto e = collectException(requestHTTP(url.dup, (scope req) {
                    req.method = method;
                    //req.writeBody( quary.representation() );
                    req.headers["X-MBX-APIKEY"] = keySecret.key;
                }, (scope res) {
                    result = parseJSON(res.bodyReader.readAllUTF8());
                    if (res.statusCode != 200)
                    {
                        if(result["code"].get!long == -1021)
                            writeln("Yet again window problem in window" );
                    }
                }));
            if (e)
            {
                writeln("Exception was caught while making the binance private call url: ", url, " exception: ", e );
                return false;
            }

        }
        catch (std.json.JSONException e)
        {
            writeln("Exception was caught while making the binance private call: ", url, " exception: ", e );
            return false;
        }

        scope (failure)
        {
            writeln("Exception was caught while binance private data: ", url);
            return false;
        }
        return true;
    }


    string MakeAPICall(string url, string[string] params = null)
    {
        import std.conv : to;
        import vibe.http.client;
        import vibe.stream.operations : readAllUTF8;
        import vibe.core.core : sleep;
        import vibe.core.core;
        import vibe.core.concurrency;
        import std.stdio : writeln;		

        string returnVal;
        try
        {
            auto e = collectException(requestHTTP(url.dup, (scope req) {
                    req.headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/112.0.0.0 Safari/537.36";
                    req.headers["Accept"] = "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,image/apng,*/*;q=0.8";
                    req.headers["Accept-Language"] = "en-US,en;q=0.9";
                    req.headers["Connection"] = "keep-alive";
                    if (params != null)
                        req.writeFormBody(params);
                }, (scope res) {
                    //writeln("Alert ", res.bodyReader.readAllUTF8());
                    returnVal = res.bodyReader.readAllUTF8();
                }));
            if (e)
            {
                writeln("Exception was caught while making the binance private call: ", url);
                return "";
            }
        } 
        catch (Exception e)
        {
            writeln("Exception was caught while making the public binance call: ", url, " ", e);
            return "";
        }

        scope (failure)
        {
            writeln("Exception was caught while public data: ", url);
            return "";
        }
        return returnVal;        
    }

    bool PrivateCallNoSignature(string paramUrl, string[string] params,
            ref JSONValue result, HTTPMethod method)
    {
        import std.conv : to;
        import std.conv : to;
        import vibe.http.client;
        import vibe.stream.operations : readAllUTF8;
        import vibe.core.core : sleep;
        import vibe.core.core;
        import vibe.core.concurrency;

        string url = "https://api.binance.com/api/v3/" ~ paramUrl;

        try
        {
            auto e = collectException(requestHTTP(url.dup, (scope req) {
                    req.method = method;
                    req.headers["X-MBX-APIKEY"] = keySecret.key;
                    if (params != null)
                        req.writeFormBody(params);
                }, (scope res) {
                    result = parseJSON(res.bodyReader.readAllUTF8());
                    //result = parseJsonString(res.bodyReader.readAllUTF8());
                }));

            if (e)
            {
                writeln("Exception was caught while making the binance private call: ", url);
                return false;
            }
        }
        catch (std.json.JSONException e)
        {
            writeln("Exception was caught while making the binance private call: ", url);
            return false;
        }

        scope (failure)
        {
            writeln("Exception was caught while binance private data: ", url);
            return false;
        }
        return true;
    }

    bool KeepSocketAlive(CallBack)(string name, string txName, WebSocketType socketType, CallBack callBackfunction)
    {
        string uniqStreamName = name.toLower ~ txName.toLower ~ to!string(socketType);
        auto socketPair = (uniqStreamName in sockets);
        if (socketPair)
        {
            return CallBackLoop(name, txName, socketType,callBackfunction);
        }
        else
        {
            return false;
        }
    }

    bool KeepSocketAlive(CallBack)(string uniqStreamName,CallBack callBackfunction)
    {
        auto socketPair = (uniqStreamName in sockets);
        if (socketPair)
        {
            CallBackLoop(uniqStreamName,callBackfunction);
            return true;
        }
        else
        {
            return false;
        }
    }

    bool LaunchSocket(CallBack)(string name, string txName, WebSocketType socketType,
            CallBack callBackfunction)
    {
        InitSocket(name, txName, socketType, callBackfunction);
        return true;
    }

    bool LaunchSocket(CallBack)(string uniqStreamName, CallBack callBackfunction)
    {
        InitSocket(uniqStreamName, callBackfunction, WebSocketType.User);
        return true;
    }

    SocketData GetSocket(string uniqueName)
    {
        SocketData* socketPair = (uniqueName in sockets);
        if (socketPair != null)
            return *socketPair;
        return null;
    }

    bool CloseSocket(string name, string txName, WebSocketType socketType)
    {
        auto nameLower = name.toLower;
        auto txLower = txName.toLower;
        string uniqStreamName = nameLower ~ txLower ~ to!string(socketType);
        return CloseSocket(uniqStreamName);
    }

    bool CloseSocket(string uniqStreamName)
    {
        import std.process : spawnProcess, executeShell;

        auto socket = GetSocket(uniqStreamName);
        if (!socket)
        {
            writeln(" Socket which is to be removed does not exists ");
            return false;
        }
        auto returnVal = sockets.remove(uniqStreamName);
        socket.Close();
        return returnVal;
    }

    size_t GetMemorySize()
    {
        import std.algorithm;

        size_t returnVal = 0;
        Tuple!(string, size_t)[] topTenNamesAndSize;

        foreach( ref SocketData socket; sockets.values)
        {
            size_t currentSize = socket.m_webSocket.GetMemorySize();
            topTenNamesAndSize ~= tuple(socket.m_exchangePair, currentSize);

            //implement topTenNamesAndSize = socket.m_exchangePair ~ " " ~ currentSize;
            returnVal += currentSize;
        }
        //topTenNamesAndSize.sort!((a, b) => a[1] < b[1]);
        //writeln("Top 10 memory-consuming sockets:");
        //foreach (i, pair; topTenNamesAndSize[0 .. 10])
        //{
        //    writeln(pair[0], " - ", pair[1]/1024, " bytes");
        //}
//
        //foreach (i, pair; topTenNamesAndSize.reverse[0 .. 10])
        //{
        //    writeln(pair[0], " - ", pair[1]/1024, " bytes");
        //}
        return returnVal; 
    }

    void AddToGlobalSocket(string exchangepairName)
    {
        if(globalSocketHandler)
        {
            string exchangePair = exchangepairName ~ "USDT";
            exchangePair = exchangePair.toLower();     
            globalSocketHandler.AddCurrency(exchangePair);
        }

    }

private:

    SocketData InitSocket(CallBack)(string name, string txName, WebSocketType socketType,
            CallBack callBackfunction)
    {
        string exchangepairName = name.toLower ~ txName.toLower;
        return InitSocket(exchangepairName, callBackfunction, socketType);
    }

    SocketData InitSocket(CallBack)(string exchangepairName, CallBack callBackfunction, 
                                    WebSocketType socketType)
    {
        string uniqStreamName = exchangepairName;
        if (socketType != WebSocketType.User)
            uniqStreamName ~= to!string(socketType);

        bool usingGlobal =  globalSocketHandler && socketType != WebSocketType.User;
        if (!usingGlobal && uniqStreamName in sockets)
        { 
            writeln("Socket with unique name: ", uniqStreamName,
                    " was already existed close it first");
            CloseSocket(uniqStreamName);       
        }
        writeln("Alert: ", uniqStreamName, " is being created");
        if(!usingGlobal)
            writeln( " Connecting socket: ", uniqStreamName);
        SocketData socketData = new SocketData(exchangepairName, callBackfunction, socketType, globalSocketHandler);
        sockets[uniqStreamName] = socketData;
        if(!usingGlobal)
            writeln( " New socket created: ", uniqStreamName);
        return socketData;
    }

    bool CallBackLoop(CallBack)(string name, string txName, WebSocketType socketType, CallBack callBackfunction)
    {
        import std.algorithm : filter, each;
        import std.process : tryWait;

        string uniqStreamName = name.toLower ~ txName.toLower ~ to!string(socketType);
        auto socketData = GetSocket(uniqStreamName);
        if (!socketData)
        {
            writeln(" Please be sure socket is initiliazed: ", uniqStreamName);
            return false;
        }
        return socketData.Recieve(socketType,callBackfunction);
    }

    short CallBackLoop(CallBack)(string uniqStreamName, CallBack callBackfunction)
    {
        import std.algorithm : filter, each;
        import std.process : tryWait;

        auto socketData = GetSocket(uniqStreamName);
        if (!socketData)
        {
            writeln(" Please be sure socket is initiliazed: ", uniqStreamName);
            return -1;
        }
        socketData.Recieve(WebSocketType.User,callBackfunction);

        return true;
    }

    SocketData[string] sockets;
}

unittest
{
    return;
    import vibe.core.sync;
    import vibe.core.concurrency;
    import std.process;
    import Currencies.CurrencyIniter;
    import core.stdc.stdlib : abort;
    writeln("***** BinanceHelper Tests  *****");
    auto helper = new BinanceHelper();

    writeln(helper.MakeAPICall("https://api.alternative.me/fng/"));
    abort();
    void testFoo(ref JSONValue json)
    {
        writeln(json);
    }
    //helper.InitGlobalSocketHandler(2, ["btc","eth","bnt"]); 
    helper.InitGlobalSocketHandler(24); 
    auto initCurrencies = new CurrencyInitiliazer(1);
    auto allcurrentcies = initCurrencies.ChunkedExchangePairNames(0);
    writeln("All currencies: ", allcurrentcies);
    Thread.sleep(40.seconds);
    foreach (name; allcurrentcies)
    {
        auto result = helper.LaunchSocket(name, "", WebSocketType.Depth, &testFoo );
        result = helper.LaunchSocket(name, "", WebSocketType.Trade, &testFoo );    
    }

    while(true)
    {
        foreach (name; allcurrentcies)
        {
            helper.KeepSocketAlive(name, "", WebSocketType.Trade, &testFoo);
            helper.KeepSocketAlive(name, "", WebSocketType.Depth, &testFoo);
            writeln("Memory size: ", helper.GetMemorySize()/1024);
        }
        Thread.sleep(1000.msecs);


    }
    helper.InitGlobalSocketHandler(2, ["xrp","eth","bnt"]); 
    //helper.InitGlobalSocketHandler(24); 
    //auto initCurrencies = new CurrencyInitiliazer(1);
    //auto allcurrentcies = initCurrencies.ChunkedExchangePairNames(0);
    //foreach (name; allcurrentcies)
    //{
    //    auto result = helper.LaunchSocket(name, "usdt", WebSocketType.Depth, &testFoo );
    //    result = helper.LaunchSocket(name, "usdt", WebSocketType.Trade, &testFoo );    
    //}
//
    //while(true)
    //{
    //    foreach (name; allcurrentcies)
    //    {
    //        helper.KeepSocketAlive(name, "usdt", WebSocketType.Trade, &testFoo);
    //        writeln("Memory size: ", helper.GetMemorySize()/1024);
    //        Thread.sleep(100.msecs);
    //    }
//
    //}

    // I expect LaunchSocket to be called with async normally
    auto result = helper.LaunchSocket("xrp", "usdt", WebSocketType.Depth, &testFoo );
    result      = helper.LaunchSocket("eth", "usdt", WebSocketType.Depth, &testFoo );
    result      = helper.LaunchSocket("xrp", "usdt", WebSocketType.Trade, &testFoo );
    result      = helper.LaunchSocket("eth", "usdt", WebSocketType.Trade, &testFoo );

    for (size_t i = 0; i < 5; i++)
    {
        assert( helper.KeepSocketAlive("eth", "usdt", WebSocketType.Trade, &testFoo) == true );
        assert( helper.KeepSocketAlive("xrp",  "usdt", WebSocketType.Trade, &testFoo) == true );
        assert( helper.KeepSocketAlive("eth", "usdt", WebSocketType.Depth, &testFoo) == true );
        assert( helper.KeepSocketAlive("xrp",  "usdt", WebSocketType.Depth, &testFoo) == true );
        writeln("Memory size: ", helper.GetMemorySize()/1024);
        Thread.sleep(1.seconds);
    }
    writeln("Extra socket starting");
    helper.AddToGlobalSocket("trump");
    helper.LaunchSocket("trump", "usdt", WebSocketType.Depth, &testFoo);
    for (size_t i = 0; i < 15; i++)
    {
        assert( helper.KeepSocketAlive("trump",  "usdt", WebSocketType.Depth, &testFoo) == true );
        Thread.sleep(1.seconds);
    }

    writeln("***** BinanceHelper Tests Closing ********** ");
    //helper.KeepSocketAlive("eth", "btc", "aggTrade");
    helper.CloseSocket("eth", "usdt", WebSocketType.Depth);
    helper.CloseSocket("xrp", "usdt", WebSocketType.Depth);
    helper.CloseSocket("eth", "usdt", WebSocketType.Trade);
    helper.CloseSocket("xrp", "usdt", WebSocketType.Trade);
    helper.CloseSocket("trump", "usdt", WebSocketType.Trade);

    assert(helper.sockets.keys.length == 0);
    //assert(helper.KeepSocketAlive("eth", "btc", "aggTrade", &testFoo) == false);
    //assert(helper.KeepSocketAlive("eth", "usdt",  WebSocketType.Trade, &testFoo) == false);
}
