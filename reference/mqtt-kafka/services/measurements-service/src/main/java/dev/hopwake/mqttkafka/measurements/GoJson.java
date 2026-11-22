package dev.hopwake.mqttkafka.measurements;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import com.google.gson.internal.LazilyParsedNumber;
import java.math.BigDecimal;
import java.util.Map;

/**
 * Rewrites the numbers in JSON the way Go's protojson writes them: 12345 rather than 12345.0,
 * 1e-07 as 1e-7, 1e+21 for large ones. The latest readings table keeps numbers as written, so this
 * keeps what it serves the same as with the Go stand-in.
 */
final class GoJson {
    static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

    private GoJson() {
    }

    static String normalize(String json) {
        return GSON.toJson(rewrite(JsonParser.parseString(json)));
    }

    private static JsonElement rewrite(JsonElement e) {
        if (e.isJsonObject()) {
            JsonObject out = new JsonObject();
            for (Map.Entry<String, JsonElement> m : e.getAsJsonObject().entrySet()) {
                out.add(m.getKey(), rewrite(m.getValue()));
            }
            return out;
        }
        if (e.isJsonArray()) {
            JsonArray out = new JsonArray();
            e.getAsJsonArray().forEach(x -> out.add(rewrite(x)));
            return out;
        }
        if (e.isJsonPrimitive() && e.getAsJsonPrimitive().isNumber()) {
            return new JsonPrimitive(new LazilyParsedNumber(number(e.getAsJsonPrimitive().getAsString())));
        }
        return e;
    }

    /** A JSON number token, written as Go writes the same value. */
    static String number(String token) {
        BigDecimal d = new BigDecimal(token);
        if (d.signum() == 0) {
            return token.startsWith("-") ? "-0" : "0";
        }
        d = d.stripTrailingZeros();
        BigDecimal abs = d.abs();
        if (abs.compareTo(new BigDecimal("1e-6")) >= 0 && abs.compareTo(new BigDecimal("1e21")) < 0) {
            return d.toPlainString();
        }
        // Go's 'e' format: d.ddde-7, d.ddde+21 (at least two exponent digits when positive).
        String digits = d.unscaledValue().abs().toString();
        int exp = digits.length() - 1 - d.scale();
        StringBuilder b = new StringBuilder();
        if (d.signum() < 0) {
            b.append('-');
        }
        b.append(digits.charAt(0));
        if (digits.length() > 1) {
            b.append('.').append(digits, 1, digits.length());
        }
        b.append('e').append(exp < 0 ? '-' : '+');
        int e = Math.abs(exp);
        if (exp > 0 && e < 10) {
            b.append('0');
        }
        return b.append(e).toString();
    }
}
