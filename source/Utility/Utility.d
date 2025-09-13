module Utility.Utility;

import std.string;

string BinancePriceClipping(double price)
{
    import std.format;

    string priceCliped = format("%0.8f", price);
    if (price > 0.001)
        priceCliped = format("%0.6f", price);
    else if (price > 0.0001)
        priceCliped = format("%0.7f", price);
    return priceCliped;
}

double NormalizeThePrice(double price, double tickSize)
{
    import std.math : floor, round;

    double inverseTickSize = 1.0 / tickSize;
    return round(floor(price * inverseTickSize)) * tickSize;
}

double IncreaseIfSame(double price, double comparePrice, double tickSize)
{
    import std.math : floor, round;

    if (price < comparePrice + tickSize)
        return comparePrice + tickSize;
    else
        return price;
}

string PriceClipping(double price)
{
    import std.algorithm : stripRight;
    import std.format : format;

    string priceCliped = format("%0.8f", price);
    return priceCliped.stripRight('0');
}
