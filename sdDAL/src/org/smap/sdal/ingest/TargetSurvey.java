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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;

/*
 * The survey a mapping target writes to: its main form's questions, as recorded in the survey definition.
 * Table and column names used in sql come only from here
 */
public class TargetSurvey {

	/*
	 * Question types a value can be read into
	 */
	public static final HashSet<String> TYPES = new HashSet<> (Arrays.asList(
			"string", "int", "decimal", "range", "date", "dateTime", "time", "select1", "select",
			"barcode", "calculate"));

	public int sId;
	public String ident;
	public String name;
	public int version;
	public int pId;
	public String tableName;
	public int fId;
	public String defLang;
	public LinkedHashMap<String, Question> questions = new LinkedHashMap<> ();

	public static class Question {
		public String name;
		public String column;
		public String type;
		public int listId;
		public String appearance;
		public ArrayList<String []> choices;		// value, label
	}

	/*
	 * Null if the organisation has no survey with this ident that has not been deleted
	 */
	public static TargetSurvey get(Connection sd, int oId, String ident) throws SQLException {

		if(ident == null) {
			return null;
		}
		TargetSurvey t = null;
		String sql = "select s.s_id, s.ident, s.display_name, s.version, s.p_id, s.def_lang, f.f_id, f.table_name "
				+ "from survey s, project p, form f "
				+ "where s.ident = ? "
				+ "and s.p_id = p.id "
				+ "and p.o_id = ? "
				+ "and not s.deleted "
				+ "and f.s_id = s.s_id "
				+ "and f.parentform = 0";
		String sqlQuestions = "select qname, column_name, qtype, l_id, appearance from question "
				+ "where f_id = ? "
				+ "and not soft_deleted "
				+ "order by seq";

		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, ident);
			pstmt.setInt(2, oId);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				t = new TargetSurvey();
				t.sId = rs.getInt(1);
				t.ident = rs.getString(2);
				t.name = rs.getString(3);
				t.version = rs.getInt(4);
				t.pId = rs.getInt(5);
				t.defLang = rs.getString(6);
				t.fId = rs.getInt(7);
				t.tableName = rs.getString(8);
			}
		}
		if(t != null) {
			try (PreparedStatement pstmt = sd.prepareStatement(sqlQuestions)) {
				pstmt.setInt(1, t.fId);
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					Question q = new Question();
					q.name = rs.getString(1);
					q.column = rs.getString(2);
					q.type = rs.getString(3);
					q.listId = rs.getInt(4);
					q.appearance = rs.getString(5);
					t.questions.put(q.name, q);
				}
			}
		}
		return t;
	}

	/*
	 * True if the user can submit to the survey: the same test as Authorise.isValidSurvey (a member of the
	 * survey's project and, unless a super user, holding one of its roles if it has any) without closing the connection
	 */
	public boolean canAccess(Connection sd, String user, boolean superUser) throws SQLException {
		StringBuilder sql = new StringBuilder("select count(*) from survey s, users u, user_project up "
				+ "where u.id = up.u_id "
				+ "and s.p_id = up.p_id "
				+ "and s.s_id = ? "
				+ "and u.ident = ? "
				+ "and not s.deleted ");
		if(!superUser) {
			sql.append(org.smap.sdal.Utilities.GeneralUtilityMethods.getSurveyRBAC());
		}
		try (PreparedStatement pstmt = sd.prepareStatement(sql.toString())) {
			pstmt.setInt(1, sId);
			pstmt.setString(2, user);
			if(!superUser) {
				pstmt.setString(3, user);
			}
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getInt(1) > 0;
		}
	}

	/*
	 * The choices of a select question: value and label in the survey's default language.  Empty if they are not held in the survey
	 */
	public List<String []> getChoices(Connection sd, Question q) throws SQLException {
		if(q.choices == null) {
			q.choices = new ArrayList<> ();
			if(q.appearance != null && q.appearance.toLowerCase().contains("search(")) {
				return q.choices;		// Choices come from a file, the options held are only the names of its columns
			}
			String sql = "select o.ovalue, t.value "
					+ "from option o "
					+ "left outer join translation t "
					+ "on t.text_id = o.label_id and t.s_id = ? and t.type = 'none' "
					+ "and t.language = coalesce(?, (select min(language) from translation where s_id = ?)) "
					+ "where o.l_id = ? "
					+ "and not o.externalfile "
					+ "order by o.seq";
			try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
				pstmt.setInt(1, sId);
				pstmt.setString(2, defLang);
				pstmt.setInt(3, sId);
				pstmt.setInt(4, q.listId);
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					q.choices.add(new String [] {rs.getString(1), rs.getString(2)});
				}
			}
		}
		return q.choices;
	}

	/*
	 * Column names in the results table, empty if the table has not been created yet
	 */
	public HashMap<String, Boolean> getTableColumns(Connection cResults) throws SQLException {
		HashMap<String, Boolean> cols = new HashMap<> ();
		String sql = "select column_name from information_schema.columns where table_schema = 'public' and table_name = ?";
		try (PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setString(1, tableName);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				cols.put(rs.getString(1), true);
			}
		}
		return cols;
	}
}
