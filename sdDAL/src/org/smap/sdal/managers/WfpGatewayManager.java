package org.smap.sdal.managers;

/*
This file is part of SMAP.

SMAP is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

SMAP is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with SMAP.  If not, see <http://www.gnu.org/licenses/>.
*/

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

import org.smap.sdal.model.Interface;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/*
 * Calls to the WFP API Gateway for the Inter-Agency CFM
 *
 * Authentication is OAuth 2.0 client credentials: a token is fetched with the client id and
 * secret and cached until shortly before it expires.  The URLs are settings of the interface
 * rather than constants, WFP has moved its gateway before.
 *
 * Reference data (categories, feedback types, locations and so on) comes from the mapping
 * endpoints.  The shape of their responses is not fixed here: a resource names the path to a
 * list in the response, and each item of that list becomes a row.
 */
public class WfpGatewayManager {

	private static Logger log = Logger.getLogger(WfpGatewayManager.class.getName());

	public static final String DEFAULT_API_BASE = "https://gateway.api.wfp.org";

	public static final String RESOURCE_DATALINK = "datalink";		// getDataLinkAll
	public static final String RESOURCE_LOCATIONS = "locations";	// BusinessCenters location hierarchy

	private static final int MAX_ERROR_BODY = 300;
	private static final int MAX_DEPTH = 4;

	private static final HttpClient client = HttpClient.newBuilder()
			.connectTimeout(Duration.ofSeconds(15))
			.followRedirects(HttpClient.Redirect.NEVER)
			.build();

	private static class Token {
		String value;
		long expires;
	}
	private static final ConcurrentHashMap<Integer, Token> tokens = new ConcurrentHashMap<>();

	/*
	 * Forget cached tokens for an interface, for example when its settings change
	 */
	public static void clearToken(int interfaceId) {
		tokens.remove(interfaceId);
	}

	/*
	 * Get a token and read the mapping data, as a check that the settings work
	 * Returns a one line summary
	 */
	public String test(Interface i) throws Exception {
		JsonElement data = getJson(i, url(i, RESOURCE_DATALINK));
		List<String> paths = listPaths(data);
		return "WFP Gateway: connected, mapping data has " + paths.size()
				+ " list" + (paths.size() == 1 ? "" : "s");
	}

	/*
	 * The lists in a resource's response, so someone setting up a resource can choose one
	 */
	public List<String> getPaths(Interface i, String resource) throws Exception {
		return listPaths(getJson(i, url(i, resource)));
	}

	/*
	 * The rows of one list in a resource's response
	 */
	public List<Map<String, String>> getRows(Interface i, String resource, String path) throws Exception {
		JsonElement data = getJson(i, url(i, resource));
		JsonElement list = navigate(data, path);
		if(list == null || !list.isJsonArray()) {
			throw new Exception("No list found at '" + (path == null ? "" : path) + "'");
		}
		return toRows(list.getAsJsonArray());
	}

	// -------------------------------------------------------------------------
	// Events
	// -------------------------------------------------------------------------

	/*
	 * The channel of an agency in this interface's environment and country
	 */
	public static String channel(Interface i, String agency) throws Exception {
		return "wfp.cfm-ia." + nvl(i.getConfig("env"), "dev") + "." + required(i, "country").toLowerCase()
				+ "." + agency.trim().toLowerCase();
	}

	/*
	 * The events endpoint.  A setting can override it, the guide's endpoint has moved before
	 */
	public static String eventUrl(Interface i) {
		String url = i.getConfig("event_url");
		if(url != null && !url.trim().isEmpty()) {
			return url.trim();
		}
		String env = nvl(i.getConfig("env"), "dev");
		String host = "prod".equals(env) ? "api.wfp.org" : "api-" + env + ".wfp.org";
		return "https://" + host + "/event-gateway/1.1.0/event";
	}

	/*
	 * Push an event to the target agency's channel
	 * Retried after 2, 4 and 8 seconds on a server or network error, as the guide recommends.  A
	 * rejected token is renewed once.  A bad request is not retried, sending it again cannot help
	 */
	public void sendEvent(Interface i, String channel, JsonObject event) throws Exception {
		String body = event.toString();
		long[] waits = {0, 2000, 4000, 8000};
		boolean renewed = false;
		Exception last = null;

		for(int attempt = 0; attempt < waits.length; attempt++) {
			if(waits[attempt] > 0) {
				Thread.sleep(waits[attempt]);
			}
			HttpResponse<String> resp;
			try {
				HttpRequest req = HttpRequest.newBuilder(URI.create(eventUrl(i)))
						.timeout(Duration.ofSeconds(30))
						.header("Authorization", "Bearer " + getToken(i))
						.header("Content-Type", "application/json")
						.header("Accept", "application/json")
						.header("x-event-channel", channel)
						.POST(HttpRequest.BodyPublishers.ofString(body))
						.build();
				resp = send(req);
			} catch (Exception e) {
				last = e;
				if(e.getMessage() != null && e.getMessage().startsWith("Not reachable")) {
					continue;
				}
				throw e;		// Settings, not something a retry can fix
			}

			int status = resp.statusCode();
			if(status >= 200 && status < 300) {
				return;
			}
			last = new Exception("WFP event: HTTP " + status + " " + shorten(resp.body()));
			if(status == 401 && !renewed) {
				clearToken(i.id);
				renewed = true;
				attempt--;		// Does not count as a retry
				continue;
			}
			if(status < 500) {
				throw last;
			}
		}
		throw last;
	}

	// -------------------------------------------------------------------------
	// HTTP
	// -------------------------------------------------------------------------

	private String url(Interface i, String resource) throws Exception {
		String base = trimSlash(i.getConfig("api_base"));
		if(base == null || base.isEmpty()) {
			base = DEFAULT_API_BASE;
		}
		String env = enc(nvl(i.getConfig("env"), "dev"));
		if(RESOURCE_DATALINK.equals(resource)) {
			return base + "/sugarcrm/v1/getDataLinkAll/" + enc(required(i, "country")) + "?env=" + env;
		} else if(RESOURCE_LOCATIONS.equals(resource)) {
			return base + "/sugarcrm/v1/BusinessCenters/" + enc(required(i, "country_id"))
					+ "/link/ie_locations_business_centers_1?env=" + env;
		}
		throw new Exception("Unknown WFP resource: " + resource);
	}

	private JsonElement getJson(Interface i, String url) throws Exception {
		HttpRequest req = HttpRequest.newBuilder(URI.create(url))
				.timeout(Duration.ofSeconds(60))
				.header("Authorization", "Bearer " + getToken(i))
				.header("Accept", "application/json")
				.GET()
				.build();
		HttpResponse<String> resp = send(req);
		if(resp.statusCode() == 401) {
			clearToken(i.id);		// Revoked or expired early, the next call fetches a new one
		}
		if(resp.statusCode() < 200 || resp.statusCode() >= 300) {
			throw new Exception("WFP Gateway: HTTP " + resp.statusCode() + " " + shorten(resp.body()));
		}
		return JsonParser.parseString(resp.body());
	}

	/*
	 * Network failures often have no message, an unknown host for one, so say which host
	 * could not be reached and why
	 */
	private HttpResponse<String> send(HttpRequest req) throws Exception {
		try {
			return client.send(req, HttpResponse.BodyHandlers.ofString());
		} catch (IOException e) {
			Throwable c = e;
			String msg = null;
			while(c != null && msg == null) {
				msg = c.getMessage();
				if(msg == null) {
					msg = c.getCause() == null ? c.getClass().getSimpleName() : null;
				}
				c = c.getCause();
			}
			throw new Exception("Not reachable: " + req.uri().getHost() + ": " + msg);
		}
	}

	private String getToken(Interface i) throws Exception {
		Token t = tokens.get(i.id);
		if(t != null && t.expires > System.currentTimeMillis()) {
			return t.value;
		}

		String tokenUrl = required(i, "token_url");
		String clientId = required(i, "client_id");
		String secret = i.getSecret("client_secret");
		if(secret == null || secret.isEmpty()) {
			throw new Exception("The client secret has not been set");
		}

		StringBuilder form = new StringBuilder("grant_type=client_credentials");
		String scope = i.getConfig("scope");
		if(scope != null && !scope.trim().isEmpty()) {
			form.append("&scope=").append(enc(scope.trim()));
		}
		String basic = Base64.getEncoder().encodeToString(
				(clientId + ":" + secret).getBytes(StandardCharsets.UTF_8));

		HttpRequest req = HttpRequest.newBuilder(URI.create(tokenUrl))
				.timeout(Duration.ofSeconds(30))
				.header("Authorization", "Basic " + basic)
				.header("Content-Type", "application/x-www-form-urlencoded")
				.header("Accept", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString(form.toString()))
				.build();
		HttpResponse<String> resp = send(req);
		if(resp.statusCode() < 200 || resp.statusCode() >= 300) {
			throw new Exception("WFP token request failed: HTTP " + resp.statusCode() + " " + shorten(resp.body()));
		}

		JsonObject o = JsonParser.parseString(resp.body()).getAsJsonObject();
		if(!o.has("access_token")) {
			throw new Exception("WFP token request returned no token");
		}
		t = new Token();
		t.value = o.get("access_token").getAsString();
		long life = o.has("expires_in") ? o.get("expires_in").getAsLong() : 300;
		t.expires = System.currentTimeMillis() + Math.max(0, life - 60) * 1000;	// Renew a minute early
		tokens.put(i.id, t);
		log.info("WFP Gateway: new token for interface " + i.id);
		return t.value;
	}

	// -------------------------------------------------------------------------
	// Turning a response into rows
	// -------------------------------------------------------------------------

	/*
	 * Dot separated path to a list, empty for the response itself
	 */
	static JsonElement navigate(JsonElement e, String path) {
		if(path == null || path.trim().isEmpty()) {
			return e;
		}
		for(String part : path.trim().split("\\.")) {
			if(e == null || !e.isJsonObject()) {
				return null;
			}
			e = e.getAsJsonObject().get(part);
		}
		return e;
	}

	/*
	 * Every path to a list of objects or values, with its size
	 */
	static List<String> listPaths(JsonElement e) {
		List<String> paths = new ArrayList<>();
		addPaths(e, "", paths, 0);
		return paths;
	}

	private static void addPaths(JsonElement e, String prefix, List<String> paths, int depth) {
		if(e == null || depth > MAX_DEPTH) {
			return;
		}
		if(e.isJsonArray()) {
			paths.add(prefix);
		} else if(e.isJsonObject()) {
			for(Map.Entry<String, JsonElement> f : e.getAsJsonObject().entrySet()) {
				addPaths(f.getValue(), prefix.isEmpty() ? f.getKey() : prefix + "." + f.getKey(), paths, depth + 1);
			}
		}
	}

	/*
	 * Each item becomes a row.  Values are kept, an object holding an id and name (the form WFP
	 * uses for coded values) becomes two columns, anything deeper is left out.  Every row gets
	 * every column, the table is built from the first row's columns
	 */
	static List<Map<String, String>> toRows(JsonArray list) {
		List<Map<String, String>> rows = new ArrayList<>();
		LinkedHashSet<String> columns = new LinkedHashSet<>();
		for(JsonElement item : list) {
			Map<String, String> row = new LinkedHashMap<>();
			if(item.isJsonObject()) {
				flatten(item.getAsJsonObject(), "", row);
			} else if(item.isJsonPrimitive()) {
				row.put("value", item.getAsString());
			}
			if(!row.isEmpty()) {
				columns.addAll(row.keySet());
				rows.add(row);
			}
		}
		List<Map<String, String>> out = new ArrayList<>();
		for(Map<String, String> row : rows) {
			Map<String, String> full = new LinkedHashMap<>();
			for(String c : columns) {
				String v = row.get(c);
				full.put(c, v == null ? "" : v);
			}
			out.add(full);
		}
		return out;
	}

	private static void flatten(JsonObject o, String prefix, Map<String, String> row) {
		for(Map.Entry<String, JsonElement> f : o.entrySet()) {
			String key = prefix.isEmpty() ? f.getKey() : prefix + "_" + f.getKey();
			JsonElement v = f.getValue();
			if(v == null || v.isJsonNull()) {
				row.put(key, "");
			} else if(v.isJsonPrimitive()) {
				row.put(key, v.getAsString());
			} else if(v.isJsonObject() && prefix.isEmpty()) {
				flatten(v.getAsJsonObject(), key, row);		// One level, enough for {id, name}
			}
		}
	}

	// -------------------------------------------------------------------------
	// Helpers
	// -------------------------------------------------------------------------

	private static String required(Interface i, String key) throws Exception {
		String v = i.getConfig(key);
		if(v == null || v.trim().isEmpty()) {
			throw new Exception("The WFP setting '" + key + "' has not been set");
		}
		return v.trim();
	}

	private static String enc(String s) {
		return URLEncoder.encode(s, StandardCharsets.UTF_8);
	}

	private static String nvl(String s, String def) {
		return (s == null || s.trim().isEmpty()) ? def : s.trim();
	}

	private static String trimSlash(String s) {
		if(s == null) {
			return null;
		}
		String u = s.trim();
		while(u.endsWith("/")) {
			u = u.substring(0, u.length() - 1);
		}
		return u;
	}

	private static String shorten(String body) {
		if(body == null) {
			return "";
		}
		return body.length() > MAX_ERROR_BODY ? body.substring(0, MAX_ERROR_BODY) + "..." : body;
	}
}
