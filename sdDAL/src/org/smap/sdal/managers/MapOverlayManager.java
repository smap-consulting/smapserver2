package org.smap.sdal.managers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.model.MapOverlay;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.reflect.TypeToken;
import com.opencsv.CSVReader;

/*****************************************************************************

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

 ******************************************************************************/

/*
 * Map overlays, shared resources holding named polygons such as provinces or districts.  The list is kept in
 * map_overlay (sd) and the polygons in map_overlay_feature (results), where PostGIS can match records to them.
 * Uploaded as GeoJSON, or as a CSV with a geometry column holding WKT or GeoJSON, in longitude and latitude (WGS84).
 */
public class MapOverlayManager {

	private static Logger log = Logger.getLogger(MapOverlayManager.class.getName());

	public static final long MAX_FILE_SIZE = 20 * 1024 * 1024;	// 20 MB
	public static final int MAX_FEATURES = 5000;

	// Property names tried, in order, for the key when none is chosen
	private static final String [] KEY_NAMES = {"name", "shapename", "province", "district", "region", "key", "label", "id"};
	// CSV column names that hold the geometry
	private static final String [] GEOM_COLUMNS = {"geometry", "geom", "the_geom", "wkt", "shape", "polygon", "geojson"};

	private ResourceBundle localisation;

	public MapOverlayManager(ResourceBundle localisation) {
		this.localisation = localisation;
	}

	private class Feature {
		LinkedHashMap<String, String> properties = new LinkedHashMap<>();
		String geometry;
		boolean wkt;
	}

	/*
	 * The organisation's overlays
	 */
	public ArrayList<MapOverlay> getOverlays(Connection sd, int oId) throws SQLException {
		ArrayList<MapOverlay> list = new ArrayList<>();
		String sql = "select id, name, description, file_name, key_property, label_property, properties, features, "
				+ "changed_by, to_char(changed_ts, 'YYYY-MM-DD HH24:MI') as changed_ts "
				+ "from map_overlay where o_id = ? order by name";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				list.add(read(rs));
			}
		}
		return list;
	}

	/*
	 * One overlay of the organisation, null if there is none with this id
	 */
	public MapOverlay getOverlay(Connection sd, int oId, int id) throws SQLException {
		String sql = "select id, name, description, file_name, key_property, label_property, properties, features, "
				+ "changed_by, to_char(changed_ts, 'YYYY-MM-DD HH24:MI') as changed_ts "
				+ "from map_overlay where o_id = ? and id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			pstmt.setInt(2, id);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? read(rs) : null;
		}
	}

	private MapOverlay read(ResultSet rs) throws SQLException {
		MapOverlay o = new MapOverlay();
		o.id = rs.getInt("id");
		o.name = rs.getString("name");
		o.description = rs.getString("description");
		o.fileName = rs.getString("file_name");
		o.keyProperty = rs.getString("key_property");
		o.labelProperty = rs.getString("label_property");
		String p = rs.getString("properties");
		if(p != null) {
			ArrayList<String> props = new Gson().fromJson(p, new TypeToken<ArrayList<String>>() {}.getType());
			if(props != null) {
				o.properties = props;
			}
		}
		o.features = rs.getInt("features");
		o.changedBy = rs.getString("changed_by");
		o.changedTs = rs.getString("changed_ts");
		return o;
	}

	/*
	 * Add an overlay, or update one.  With a file its polygons are replaced, otherwise only its name, description
	 * and the properties used for its key and label change.  The id stays the same so maps grouped by it keep working.
	 */
	public MapOverlay save(Connection sd, Connection cResults, int oId, String user, int id, String name, String description,
			String keyProperty, String labelProperty, String fileName, InputStream in) throws Exception {

		MapOverlay existing = null;
		if(id > 0) {
			existing = getOverlay(sd, oId, id);
			if(existing == null) {
				throw new ApplicationException(localisation.getString("ov_nf"));
			}
		}

		ArrayList<Feature> features = null;
		ArrayList<String> properties;
		if(in != null) {
			features = parse(fileName, readLimited(in));
			if(features.isEmpty()) {
				throw new ApplicationException(localisation.getString("ov_none"));
			}
			if(features.size() > MAX_FEATURES) {
				throw new ApplicationException(localisation.getString("ov_many").replace("%s1", String.valueOf(MAX_FEATURES)));
			}
			LinkedHashSet<String> names = new LinkedHashSet<>();
			for(Feature f : features) {
				names.addAll(f.properties.keySet());
			}
			properties = new ArrayList<>(names);
		} else {
			properties = existing.properties;
		}

		keyProperty = chooseKey(properties, keyProperty);
		if(labelProperty == null || !properties.contains(labelProperty)) {
			labelProperty = keyProperty;
		}
		String propertiesJson = new Gson().toJson(properties);

		// The overlay's entry, a new one first gets its id
		if(id <= 0) {
			String sql = "insert into map_overlay (o_id, name, description, file_name, key_property, label_property, properties, "
					+ "features, changed_by, changed_ts) values (?, ?, ?, ?, ?, ?, ?, 0, ?, now()) returning id";
			try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
				pstmt.setInt(1, oId);
				pstmt.setString(2, name);
				pstmt.setString(3, description);
				pstmt.setString(4, fileName);
				pstmt.setString(5, keyProperty);
				pstmt.setString(6, labelProperty);
				pstmt.setString(7, propertiesJson);
				pstmt.setString(8, user);
				ResultSet rs = pstmt.executeQuery();
				rs.next();
				id = rs.getInt(1);
			}
		}

		int count;
		try {
			count = storeFeatures(cResults, id, features, keyProperty, labelProperty);
		} catch (Exception e) {
			if(existing == null) {
				delete(sd, cResults, oId, id);		// A new overlay whose polygons could not be loaded is not kept
			}
			throw e;
		}

		String sql = "update map_overlay set name = ?, description = ?, file_name = coalesce(?, file_name), key_property = ?, "
				+ "label_property = ?, properties = ?, features = ?, changed_by = ?, changed_ts = now() "
				+ "where id = ? and o_id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, name);
			pstmt.setString(2, description);
			pstmt.setString(3, in == null ? null : fileName);
			pstmt.setString(4, keyProperty);
			pstmt.setString(5, labelProperty);
			pstmt.setString(6, propertiesJson);
			pstmt.setInt(7, count);
			pstmt.setString(8, user);
			pstmt.setInt(9, id);
			pstmt.setInt(10, oId);
			pstmt.executeUpdate();
		}
		return getOverlay(sd, oId, id);
	}

	/*
	 * Delete an overlay and its polygons.  Maps grouped by it go back to showing their records ungrouped.
	 */
	public void delete(Connection sd, Connection cResults, int oId, int id) throws SQLException {
		int n;
		try (PreparedStatement pstmt = sd.prepareStatement("delete from map_overlay where id = ? and o_id = ?")) {
			pstmt.setInt(1, id);
			pstmt.setInt(2, oId);
			n = pstmt.executeUpdate();
		}
		if(n > 0) {
			try (PreparedStatement pstmt = cResults.prepareStatement("delete from map_overlay_feature where overlay_id = ?")) {
				pstmt.setInt(1, id);
				pstmt.executeUpdate();
			}
		}
	}

	/*
	 * The polygons of an overlay as GeoJSON, simplified for a preview
	 */
	public JsonObject getFeatures(Connection cResults, int id) throws SQLException {
		JsonObject fc = new JsonObject();
		fc.addProperty("type", "FeatureCollection");
		JsonArray arr = new JsonArray();
		String sql = "select key, label, ST_AsGeoJSON(ST_SimplifyPreserveTopology(the_geom, 0.005), 5) "
				+ "from map_overlay_feature where overlay_id = ? order by label, key";
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setInt(1, id);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				JsonObject f = new JsonObject();
				f.addProperty("type", "Feature");
				JsonObject props = new JsonObject();
				props.addProperty("key", rs.getString(1));
				props.addProperty("label", rs.getString(2));
				f.add("properties", props);
				String g = rs.getString(3);
				f.add("geometry", g == null ? null : JsonParser.parseString(g));
				arr.add(f);
			}
		}
		fc.add("features", arr);
		return fc;
	}

	/*
	 * The overlay as a GeoJSON file, its polygons at full detail with the properties they were uploaded with,
	 * so it can be uploaded again, for example into another organisation
	 */
	public JsonObject getFeatureFile(Connection cResults, int id) throws SQLException {
		JsonObject fc = new JsonObject();
		fc.addProperty("type", "FeatureCollection");
		JsonArray arr = new JsonArray();
		String sql = "select properties::text, ST_AsGeoJSON(the_geom) "
				+ "from map_overlay_feature where overlay_id = ? order by id";
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setInt(1, id);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				JsonObject f = new JsonObject();
				f.addProperty("type", "Feature");
				String p = rs.getString(1);
				f.add("properties", p == null ? new JsonObject() : JsonParser.parseString(p));
				String g = rs.getString(2);
				f.add("geometry", g == null ? null : JsonParser.parseString(g));
				arr.add(f);
			}
		}
		fc.add("features", arr);
		return fc;
	}

	/*
	 * The sub query giving an overlay's polygons as region_key, region_label, region_geom and region_name, for a
	 * map grouped by it.  The id is an integer checked to belong to the organisation, null if it does not.
	 */
	public String getRegionSource(Connection sd, int oId, int id) throws SQLException {
		if(getOverlay(sd, oId, id) == null) {
			return null;
		}
		return "(select f.id::text as region_key, coalesce(f.label, f.key, f.id::text) as region_label, "
				+ "f.the_geom as region_geom, f.key as region_name from map_overlay_feature f where f.overlay_id = " + id + ")";
	}

	/*
	 * Replace the overlay's polygons, when there is a file, and set each polygon's key and label from its properties
	 * Returns the number of polygons
	 */
	private int storeFeatures(Connection cResults, int id, ArrayList<Feature> features, String keyProperty,
			String labelProperty) throws Exception {

		boolean autoCommit = cResults.getAutoCommit();
		Savepoint sp = null;
		try {
			cResults.setAutoCommit(false);
			if(features != null) {
				try (PreparedStatement pstmt = cResults.prepareStatement("delete from map_overlay_feature where overlay_id = ?")) {
					pstmt.setInt(1, id);
					pstmt.executeUpdate();
				}
				String geom = "ST_Multi(ST_CollectionExtract(ST_MakeValid(%s), 3))";
				String sqlJson = "insert into map_overlay_feature (overlay_id, properties, the_geom) values (?, ?::jsonb, "
						+ String.format(geom, "ST_SetSRID(ST_GeomFromGeoJSON(?), 4326)") + ")";
				String sqlWkt = "insert into map_overlay_feature (overlay_id, properties, the_geom) values (?, ?::jsonb, "
						+ String.format(geom, "ST_GeomFromText(?, 4326)") + ")";
				Gson gson = new Gson();
				try (PreparedStatement pJson = cResults.prepareStatement(sqlJson);
						PreparedStatement pWkt = cResults.prepareStatement(sqlWkt)) {
					int n = 0;
					for(Feature f : features) {
						n++;
						PreparedStatement p = f.wkt ? pWkt : pJson;
						p.setInt(1, id);
						p.setString(2, gson.toJson(f.properties));
						p.setString(3, f.geometry);
						sp = cResults.setSavepoint();
						try {
							p.executeUpdate();
						} catch (SQLException e) {
							cResults.rollback(sp);
							log.info("Map overlay " + id + " polygon " + n + ": " + e.getMessage());
							throw new ApplicationException(localisation.getString("ov_geom").replace("%s1", String.valueOf(n)));
						}
						cResults.releaseSavepoint(sp);
						sp = null;
					}
				}
				// Points and lines leave nothing once only the polygons are kept
				try (PreparedStatement pstmt = cResults.prepareStatement(
						"delete from map_overlay_feature where overlay_id = ? and (the_geom is null or ST_IsEmpty(the_geom))")) {
					pstmt.setInt(1, id);
					pstmt.executeUpdate();
				}
				// Coordinates must be longitude and latitude
				try (PreparedStatement pstmt = cResults.prepareStatement(
						"select count(*) from map_overlay_feature where overlay_id = ? "
						+ "and (ST_XMin(the_geom) < -180 or ST_XMax(the_geom) > 180 or ST_YMin(the_geom) < -90 or ST_YMax(the_geom) > 90)")) {
					pstmt.setInt(1, id);
					ResultSet rs = pstmt.executeQuery();
					if(rs.next() && rs.getInt(1) > 0) {
						throw new ApplicationException(localisation.getString("ov_crs"));
					}
				}
			}
			try (PreparedStatement pstmt = cResults.prepareStatement("update map_overlay_feature set key = properties->>?, "
					+ "label = properties->>? where overlay_id = ?")) {
				pstmt.setString(1, keyProperty);
				pstmt.setString(2, labelProperty);
				pstmt.setInt(3, id);
				pstmt.executeUpdate();
			}
			int count = 0;
			try (PreparedStatement pstmt = cResults.prepareStatement("select count(*) from map_overlay_feature where overlay_id = ?")) {
				pstmt.setInt(1, id);
				ResultSet rs = pstmt.executeQuery();
				if(rs.next()) {
					count = rs.getInt(1);
				}
			}
			if(count == 0) {
				throw new ApplicationException(localisation.getString("ov_none"));
			}
			cResults.commit();
			return count;
		} catch (Exception e) {
			try { cResults.rollback(); } catch (Exception ex) {}
			throw e;
		} finally {
			try { cResults.setAutoCommit(autoCommit); } catch (Exception ex) {}
		}
	}

	/*
	 * The property to use as the key: the one chosen if the polygons have it, otherwise a likely name
	 */
	private String chooseKey(ArrayList<String> properties, String chosen) {
		if(chosen != null && properties.contains(chosen)) {
			return chosen;
		}
		for(String k : KEY_NAMES) {
			for(String p : properties) {
				if(p.equalsIgnoreCase(k)) {
					return p;
				}
			}
		}
		return properties.isEmpty() ? null : properties.get(0);
	}

	private String readLimited(InputStream in) throws IOException, ApplicationException {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		byte [] buf = new byte[65536];
		long total = 0;
		int n;
		while((n = in.read(buf)) > 0) {
			total += n;
			if(total > MAX_FILE_SIZE) {
				throw new ApplicationException(localisation.getString("ov_big").replace("%s1", "20"));
			}
			out.write(buf, 0, n);
		}
		String s = out.toString(StandardCharsets.UTF_8);
		if(s.startsWith("﻿")) {
			s = s.substring(1);
		}
		return s;
	}

	/*
	 * The polygons in a GeoJSON or CSV file
	 */
	private ArrayList<Feature> parse(String fileName, String content) throws Exception {
		String lower = fileName == null ? "" : fileName.toLowerCase();
		String trimmed = content.trim();
		if(lower.endsWith(".csv")) {
			return parseCsv(content);
		} else if(lower.endsWith(".geojson") || lower.endsWith(".json") || trimmed.startsWith("{")) {
			return parseGeoJson(trimmed);
		}
		throw new ApplicationException(localisation.getString("ov_file"));
	}

	private ArrayList<Feature> parseGeoJson(String content) throws ApplicationException {
		ArrayList<Feature> list = new ArrayList<>();
		JsonElement root;
		try {
			root = JsonParser.parseString(content);
		} catch (Exception e) {
			throw new ApplicationException(localisation.getString("ov_file"));
		}
		if(!root.isJsonObject()) {
			throw new ApplicationException(localisation.getString("ov_file"));
		}
		JsonObject obj = root.getAsJsonObject();
		String type = obj.has("type") && obj.get("type").isJsonPrimitive() ? obj.get("type").getAsString() : "";
		JsonArray features = new JsonArray();
		if("FeatureCollection".equals(type) && obj.has("features") && obj.get("features").isJsonArray()) {
			features = obj.getAsJsonArray("features");
		} else if("Feature".equals(type)) {
			features.add(obj);
		} else {
			throw new ApplicationException(localisation.getString("ov_file"));
		}
		for(JsonElement e : features) {
			if(!e.isJsonObject()) {
				continue;
			}
			JsonObject fo = e.getAsJsonObject();
			if(!fo.has("geometry") || !fo.get("geometry").isJsonObject()) {
				continue;
			}
			Feature f = new Feature();
			f.geometry = fo.get("geometry").toString();
			if(fo.has("properties") && fo.get("properties").isJsonObject()) {
				for(Map.Entry<String, JsonElement> p : fo.getAsJsonObject("properties").entrySet()) {
					JsonElement v = p.getValue();
					if(v != null && v.isJsonPrimitive()) {
						f.properties.put(p.getKey(), v.getAsString());
					}
				}
			}
			list.add(f);
			if(list.size() > MAX_FEATURES) {
				break;
			}
		}
		return list;
	}

	private ArrayList<Feature> parseCsv(String content) throws Exception {
		ArrayList<Feature> list = new ArrayList<>();
		try (CSVReader reader = new CSVReader(new StringReader(content))) {
			String [] header = reader.readNext();
			if(header == null) {
				return list;
			}
			int geomCol = -1;
			for(String g : GEOM_COLUMNS) {
				for(int i = 0; i < header.length && geomCol < 0; i++) {
					if(header[i] != null && header[i].trim().equalsIgnoreCase(g)) {
						geomCol = i;
					}
				}
			}
			if(geomCol < 0) {
				throw new ApplicationException(localisation.getString("ov_csv"));
			}
			String [] row;
			while((row = reader.readNext()) != null) {
				if(row.length <= geomCol || row[geomCol] == null || row[geomCol].trim().length() == 0) {
					continue;
				}
				Feature f = new Feature();
				String g = row[geomCol].trim();
				f.wkt = !g.startsWith("{");
				f.geometry = g;
				for(int i = 0; i < header.length && i < row.length; i++) {
					if(i != geomCol && header[i] != null && header[i].trim().length() > 0) {
						f.properties.put(header[i].trim(), row[i]);
					}
				}
				list.add(f);
				if(list.size() > MAX_FEATURES) {
					break;
				}
			}
		} catch (ApplicationException e) {
			throw e;
		} catch (Exception e) {
			log.log(Level.INFO, "Map overlay csv", e);
			throw new ApplicationException(localisation.getString("ov_file"));
		}
		return list;
	}
}
