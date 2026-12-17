package org.smap.sdal.ingest;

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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.ResourceBundle;
import java.util.regex.Pattern;

import org.smap.sdal.Utilities.ApplicationException;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonSyntaxException;

/*
 * Report mappings of an organisation
 */
public class ReportMappingManager {

	private static final int MAX_NAME = 200;
	private static final int MAX_TARGETS = 20;
	private static final int MAX_FIELDS = 500;

	private final ResourceBundle localisation;
	private final Gson gson = new GsonBuilder().disableHtmlEscaping().create();

	public ReportMappingManager(ResourceBundle l) {
		localisation = l;
	}

	public ArrayList<ReportMapping> getMappings(Connection sd, int oId) throws SQLException {
		ArrayList<ReportMapping> list = new ArrayList<> ();
		String sql = "select id, name, file_type, version, definition, active, changed_by, "
				+ "to_char(changed_ts, 'YYYY-MM-DD HH24:MI') "
				+ "from report_mapping "
				+ "where o_id = ? "
				+ "order by name";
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
	 * Null if the organisation has no such mapping
	 */
	public ReportMapping getMapping(Connection sd, int oId, int id) throws SQLException {
		String sql = "select id, name, file_type, version, definition, active, changed_by, "
				+ "to_char(changed_ts, 'YYYY-MM-DD HH24:MI') "
				+ "from report_mapping "
				+ "where o_id = ? "
				+ "and id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			pstmt.setInt(2, id);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				return read(rs);
			}
		}
		return null;
	}

	private ReportMapping read(ResultSet rs) throws SQLException {
		ReportMapping m = new ReportMapping();
		m.id = rs.getInt(1);
		m.name = rs.getString(2);
		m.fileType = rs.getString(3);
		m.version = rs.getInt(4);
		try {
			m.definition = gson.fromJson(rs.getString(5), ReportMapping.Definition.class);
		} catch (JsonSyntaxException e) {
			m.definition = null;
		}
		if(m.definition == null) {
			m.definition = new ReportMapping.Definition();
		}
		m.active = rs.getBoolean(6);
		m.changedBy = rs.getString(7);
		m.changedTs = rs.getString(8);
		return m;
	}

	public ReportMapping fromJson(String json) throws ApplicationException {
		ReportMapping m = null;
		try {
			m = gson.fromJson(json, ReportMapping.class);
		} catch (JsonSyntaxException e) {
			m = null;
		}
		if(m == null) {
			throw new ApplicationException(localisation.getString("ing_bad_mapping"));
		}
		return m;
	}

	public String toJson(Object o) {
		return gson.toJson(o);
	}

	/*
	 * Create a mapping, its id is returned
	 */
	public int create(Connection sd, int oId, String user, ReportMapping m) throws SQLException, ApplicationException {
		check(sd, oId, m);
		nameFree(sd, oId, m.name, 0);
		String sql = "insert into report_mapping (o_id, name, file_type, version, definition, active, changed_by, changed_ts) "
				+ "values (?, ?, ?, 1, ?, ?, ?, now()) "
				+ "returning id";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, m.name.trim());
			pstmt.setString(3, m.fileType);
			pstmt.setString(4, gson.toJson(m.definition));
			pstmt.setBoolean(5, m.active);
			pstmt.setString(6, user);
			ResultSet rs = pstmt.executeQuery();
			rs.next();
			return rs.getInt(1);
		}
	}

	/*
	 * Update a mapping, its version goes up by one.  False if the organisation has no such mapping
	 */
	public boolean update(Connection sd, int oId, String user, int id, ReportMapping m) throws SQLException, ApplicationException {
		check(sd, oId, m);
		nameFree(sd, oId, m.name, id);
		String sql = "update report_mapping set name = ?, file_type = ?, version = version + 1, definition = ?, active = ?, "
				+ "changed_by = ?, changed_ts = now() "
				+ "where o_id = ? "
				+ "and id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, m.name.trim());
			pstmt.setString(2, m.fileType);
			pstmt.setString(3, gson.toJson(m.definition));
			pstmt.setBoolean(4, m.active);
			pstmt.setString(5, user);
			pstmt.setInt(6, oId);
			pstmt.setInt(7, id);
			return pstmt.executeUpdate() > 0;
		}
	}

	/*
	 * Uploads keep the copy of the mapping they used
	 */
	public boolean delete(Connection sd, int oId, int id) throws SQLException {
		String sql = "delete from report_mapping where o_id = ? and id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			pstmt.setInt(2, id);
			return pstmt.executeUpdate() > 0;
		}
	}

	private void nameFree(Connection sd, int oId, String name, int id) throws SQLException, ApplicationException {
		String sql = "select count(*) from report_mapping where o_id = ? and name = ? and id != ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, name.trim());
			pstmt.setInt(3, id);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next() && rs.getInt(1) > 0) {
				throw new ApplicationException(localisation.getString("ing_name_used"));
			}
		}
	}

	private void check(Connection sd, int oId, ReportMapping m) throws SQLException, ApplicationException {
		ArrayList<String> problems = validate(sd, oId, m);
		if(!problems.isEmpty()) {
			throw new ApplicationException(String.join("; ", problems));
		}
	}

	/*
	 * Everything that stops a mapping from being used, empty if it can be used.  Called when it is saved, when
	 * it is listed and before a file is processed, as the surveys it writes to can change after it is saved
	 */
	public ArrayList<String> validate(Connection sd, int oId, ReportMapping m) throws SQLException {

		ArrayList<String> p = new ArrayList<> ();

		if(m.name == null || m.name.trim().length() == 0 || m.name.length() > MAX_NAME) {
			p.add(localisation.getString("ing_v_name"));
		}
		if(!ReportMapping.XLSX.equals(m.fileType) && !ReportMapping.CSV.equals(m.fileType) && !ReportMapping.PDF.equals(m.fileType)) {
			p.add(localisation.getString("ing_type"));
			return p;
		}
		boolean isPdf = ReportMapping.PDF.equals(m.fileType);
		boolean isCsv = ReportMapping.CSV.equals(m.fileType);
		ReportMapping.Definition d = m.definition;
		if(d == null) {
			p.add(localisation.getString("ing_bad_mapping"));
			return p;
		}

		// Identification rules
		if(d.identify == null || d.identify.isEmpty()) {
			p.add(localisation.getString("ing_no_rules"));
		} else {
			for(ReportMapping.Rule r : d.identify) {
				if(isPdf) {
					if(blank(r.field)) {
						p.add(localisation.getString("ing_v_rule"));
					}
				} else if(isCsv && !blank(r.column)) {
					// A heading in the first row
				} else if(!ReportFile.validCellRef(r.cell)) {
					p.add(localisation.getString("ing_v_rule"));
				}
				regexOk(r.regex, p);
			}
		}

		// File values
		HashSet<String> valueNames = new HashSet<> ();
		if(d.values != null) {
			for(ReportMapping.FileValue v : d.values) {
				if(blank(v.name) || !valueNames.add(v.name)) {
					p.add(localisation.getString("ing_v_value").replace("%s1", safe(v.name)));
				} else if(isPdf ? blank(v.field) : !ReportFile.validCellRef(v.cell)) {
					p.add(localisation.getString("ing_v_value").replace("%s1", v.name));
				}
			}
		}

		if(!blank(d.timezone)) {
			try {
				ZoneId.of(d.timezone.trim());
			} catch (Exception e) {
				p.add(localisation.getString("ing_v_tz").replace("%s1", d.timezone));
			}
		}

		// Targets
		if(d.targets == null || d.targets.isEmpty() || d.targets.size() > MAX_TARGETS) {
			p.add(localisation.getString("ing_v_targets"));
			return p;
		}
		HashSet<String> surveys = new HashSet<> ();
		for(ReportMapping.Target t : d.targets) {
			TargetSurvey ts = TargetSurvey.get(sd, oId, t.survey);
			if(ts == null) {
				p.add(localisation.getString("ing_no_survey") + ": " + safe(t.survey));
				continue;
			}
			String sn = ts.name;
			if(!surveys.add(ts.ident)) {
				p.add(localisation.getString("ing_v_twice").replace("%s1", sn));
			}

			// Rows
			if(t.rows != null) {
				if(isPdf) {
					if(t.rows.from < 1 || t.rows.to < t.rows.from || t.rows.to - t.rows.from > 1000) {
						p.add(localisation.getString("ing_v_rows").replace("%s1", sn));
					}
				} else if(t.rows.headerRow < 1 || (t.rows.firstRow != 0 && t.rows.firstRow <= t.rows.headerRow)
						|| t.rows.lastRow < 0 || (t.rows.lastRow != 0 && t.rows.lastRow < Math.max(t.rows.firstRow, t.rows.headerRow + 1))
						|| (t.rows.stop != null && !t.rows.stop.equals("blank") && !t.rows.stop.equals("end"))) {
					p.add(localisation.getString("ing_v_rows").replace("%s1", sn));
				}
			}

			// Fields
			if(t.fields == null || t.fields.isEmpty() || t.fields.size() > MAX_FIELDS) {
				p.add(localisation.getString("ing_v_fields").replace("%s1", sn));
				continue;
			}
			HashMap<String, Boolean> mapped = new HashMap<> ();
			boolean perRow = false;
			for(ReportMapping.Field f : t.fields) {
				String qn = safe(f.question);
				TargetSurvey.Question q = f.question == null ? null : ts.questions.get(f.question);
				if(q == null) {
					p.add(localisation.getString("ing_no_question").replace("%s1", qn) + " (" + sn + ")");
					continue;
				}
				if(!TargetSurvey.TYPES.contains(q.type)) {
					p.add(localisation.getString("ing_v_qtype").replace("%s1", qn).replace("%s2", q.type) + " (" + sn + ")");
				}
				if(mapped.put(f.question, true) != null) {
					p.add(localisation.getString("ing_v_q_twice").replace("%s1", qn) + " (" + sn + ")");
				}
				int sources = (blank(f.column) ? 0 : 1) + (blank(f.cell) ? 0 : 1) + (blank(f.value) ? 0 : 1)
						+ (blank(f.field) ? 0 : 1) + (f.constant == null ? 0 : 1);
				boolean ok = sources == 1;
				if(!blank(f.column)) {
					ok = ok && !isPdf && t.rows != null;
					perRow = true;
				} else if(!blank(f.cell)) {
					ok = ok && !isPdf && ReportFile.validCellRef(f.cell);
				} else if(!blank(f.value)) {
					ok = ok && valueNames.contains(f.value);
				} else if(!blank(f.field)) {
					ok = ok && isPdf;
					if(f.field.contains("{n}")) {
						ok = ok && t.rows != null;
						perRow = true;
					}
				}
				if(!ok) {
					p.add(localisation.getString("ing_v_source").replace("%s1", qn) + " (" + sn + ")");
				}
				if(!blank(f.format)) {
					try {
						DateTimeFormatter.ofPattern(f.format.trim());
					} catch (Exception e) {
						p.add(localisation.getString("ing_v_format").replace("%s1", qn));
					}
				}
				if(f.min != null && f.max != null && f.min > f.max) {
					p.add(localisation.getString("ing_v_minmax").replace("%s1", qn));
				}
				regexOk(f.regex, p);
			}
			if(t.rows != null && !perRow) {
				p.add(localisation.getString("ing_v_rowfield").replace("%s1", sn));
			}

			// Business key
			if(t.key == null || t.key.isEmpty()) {
				p.add(localisation.getString("ing_v_key").replace("%s1", sn));
			} else {
				for(String k : t.key) {
					if(!mapped.containsKey(k)) {
						p.add(localisation.getString("ing_v_key_map").replace("%s1", safe(k)).replace("%s2", sn));
					}
				}
			}
		}
		return p;
	}

	/*
	 * The surveys of a mapping the user cannot submit to, empty if they can submit to all of them
	 */
	public ArrayList<String> inaccessibleSurveys(Connection sd, int oId, String user, boolean superUser, ReportMapping m) throws SQLException {
		ArrayList<String> names = new ArrayList<> ();
		if(m.definition != null && m.definition.targets != null) {
			for(ReportMapping.Target t : m.definition.targets) {
				TargetSurvey ts = TargetSurvey.get(sd, oId, t.survey);
				if(ts == null || !ts.canAccess(sd, user, superUser)) {
					names.add(ts == null ? safe(t.survey) : ts.name);
				}
			}
		}
		return names;
	}

	private void regexOk(String regex, ArrayList<String> p) {
		if(!blank(regex)) {
			try {
				Pattern.compile(regex);
			} catch (Exception e) {
				p.add(localisation.getString("ing_v_regex").replace("%s1", regex));
			}
		}
	}

	private boolean blank(String s) {
		return s == null || s.trim().length() == 0;
	}

	private String safe(String s) {
		return s == null ? "" : s;
	}
}
