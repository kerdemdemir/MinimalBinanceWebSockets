module Utility.Enums;

enum MarketType : string
{
    BINANCE = "BINANCE",
    BITTREX = "BITTREX",
}

enum PriorityEnum : string
{
    NO = "Not Important",
    FAKE_BUY = "FAKE_BUY",
    BUY = "Buy",
}

enum JsonTag
{
    NOT_TAGGED,
    MAX,
    MIN,
    BUY,
    LAST,
    AVERAGE,
}

enum PurchaseState : string
{
    Buying = "Buying",
    Bought = "Bought",
    Selling = "Selling",
    ForceSelling = "ForceSelling",
    Sold = "Sold",
    NoState = "No State",
}

enum Strategies : string
{
    CURVE_BIN_LEARNER = "CurveBinLearner"
}

enum TradeSide
{
    BUY,
    SELL,
}

enum AnalyzeEnum
{
    REAL_TRADE,
    FIND_BOTTOM,
    AVOID_TOP,
    BIG_INCREASE,
}

enum PriceTrendSide : string
{
    UP = "UP",
    DOWN = "DOWN", 
    NO_TREND = "NOT INITED",
}

enum MarketState : string 
{
    HORRIBLE = "HORRIBLE",
    OK = "OK",
    GOOD = "GOOD", 
}

