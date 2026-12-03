package org.smap.sdal.managers;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.ResourceBundle;
import java.util.logging.Logger;

import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.model.Codebook;
import org.smap.sdal.model.CodebookChoice;
import org.smap.sdal.model.CodebookForm;
import org.smap.sdal.model.CodebookFrequencies;
import org.smap.sdal.model.CodebookVariable;
import org.smap.sdal.model.TableColumn;

/*
 * Frequencies for a codebook: counts of the answers to each question, and statistics for numbers
 * and dates, over the records the user can see.
 *
 * Which records are counted is decided by DataAggregateManager, the same rules as reading the data:
 * role row filters, view own data only and deleted records left out.  Row filters apply to the main
 * form, so the rows of a repeat are counted when their parent record is in scope.  A question whose
 * column the user's role cannot see is marked restricted and gets no figures.
 *
 * Each form is read with one query that has every figure in its select list, so a large survey is
 * scanned once per form rather than once per question.
 *
 * Text is never returned, only how many answered.  Small counts can be hidden so that a person
 * cannot be picked out from a codebook that is passed around.
 */
public class CodebookFrequencyManager {

	private static Logger log = Logger.getLogger(CodebookFrequencyManager.class.getName());

	private ResourceBundle localisation;
	private String tz;

	public CodebookFrequencyManager(ResourceBundle localisation, String tz) {
		this.localisation = localisation;
		this.tz = (tz == null) ? "UTC" : tz;
	}

	/*
	 * Get the frequencies for a codebook
	 */
	public CodebookFrequencies get(Connection sd, Connection cResults, CodebookManager cm, Codebook cb,
			String user, boolean superUser, boolean hideSmall) throws Exception {

		CodebookFrequencies fr = new CodebookFrequencies();
		fr.surveyId = cb.surveyId;
		fr.smallHidden = hideSmall;
		if(cb.forms.isEmpty()) {
			return fr;
		}

		HashMap<Integer, ArrayList<TableColumn>> columns = cm.getColumns(sd, cResults, cb, user, superUser);

		/*
		 * The records in scope, as the main form's where clause
		 */
		CodebookForm main = cb.forms.get(0);
		DataAggregateManager.Query q = new DataAggregateManager.Query();
		q.sId = cb.surveyId;
		q.sIdent = cb.surveyIdent;
		q.tableName = main.tableName;
		q.user = user;
		q.superUser = superUser;
		q.viewOwnDataOnly = GeneralUtilityMethods.isOnlyViewOwnData(sd, user);
		q.includeBad = "none";
		q.columns = columns.get(main.formId);
		DataAggregateManager.Where where = new DataAggregateManager(localisation, tz).where(sd, q);

		HashMap<Integer, CodebookForm> formsById = new HashMap<> ();
		for(CodebookForm f : cb.forms) {
			formsById.put(f.formId, f);
		}

		for(CodebookForm f : cb.forms) {
			boolean isMain = (f == main);
			ArrayList<CodebookVariable> vars = new ArrayList<> ();
			if(isMain) {
				for(CodebookVariable v : cb.meta) {
					if(v.columnName != null) {
						vars.add(v);
					}
				}
			}
			vars.addAll(f.variables);

			CodebookFrequencies.Form ff = new CodebookFrequencies.Form();
			ff.name = f.name;
			fr.forms.add(ff);

			if(f.tableName == null || !GeneralUtilityMethods.tableExists(cResults, f.tableName)) {
				// No data yet
				for(CodebookVariable v : vars) {
					CodebookFrequencies.Variable fv = new CodebookFrequencies.Variable();
					fv.name = v.name;
					fv.answered = 0L;
					fv.missing = 0L;
					ff.variables.add(fv);
				}
				continue;
			}

			FormQuery fq = buildQuery(f, isMain, scope(f, main, formsById, where.sql), vars,
					columns.get(f.formId), getTableColumns(cResults, f.tableName), tz);

			PreparedStatement pstmt = null;
			try {
				pstmt = cResults.prepareStatement(fq.sql);
				int idx = 1;
				for(String p : fq.params) {
					pstmt.setString(idx++, p);
				}
				where.setParams(pstmt, idx);
				log.info("Codebook frequencies: " + pstmt.toString());
				ResultSet rs = pstmt.executeQuery();
				if(rs.next()) {
					read(rs, fq, ff);
					if(isMain) {
						fr.records = ff.rows;
						fr.latest = fq.latest == null ? null : rs.getString(fq.latest);
					}
				}
			} finally {
				try {if(pstmt != null) {pstmt.close();}} catch (Exception e) {}
			}
		}

		if(hideSmall) {
			hideSmall(fr);
		}
		return fr;
	}

	/*
	 * The rows of a form that are in scope, as the from and where clauses
	 * A repeat's rows are in scope when their parent is
	 */
	public static String scope(CodebookForm f, CodebookForm main, HashMap<Integer, CodebookForm> formsById, String mainWhere) {
		if(f == main) {
			return " from " + f.tableName + mainWhere;
		}
		return " from " + f.tableName + " where " + f.tableName + "._bad = 'false' and " + f.tableName
				+ ".parkey in (select prikey" + scope(formsById.get(f.parentFormId), main, formsById, mainWhere) + ")";
	}

	/*
	 * The data type of each column in a results table
	 */
	private HashMap<String, String> getTableColumns(Connection cResults, String table) throws Exception {
		HashMap<String, String> cols = new HashMap<> ();
		String sql = "select column_name, data_type from information_schema.columns where table_name = ?";
		try(PreparedStatement pstmt = cResults.prepareStatement(sql)) {
			pstmt.setString(1, table);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				cols.put(rs.getString(1), rs.getString(2));
			}
		}
		return cols;
	}

	/*
	 * ------------------------------------------------------------------------------------------
	 * The query for one form
	 * Column names come from the survey definition and are checked against the results table,
	 * values are bound as parameters
	 */
	public static class FormQuery {
		public String sql;
		public ArrayList<String> params = new ArrayList<> ();
		ArrayList<VarPlan> vars = new ArrayList<> ();
		String rows;
		String latest;

		private StringBuilder select = new StringBuilder();
		private int n = 0;

		String add(String expr, String ... ps) {
			String alias = "c" + n++;
			select.append(select.length() == 0 ? "" : ", ").append(expr).append(" as ").append(alias);
			for(String p : ps) {
				params.add(p);
			}
			return alias;
		}
	}

	/* The columns of the result that hold the figures for one question */
	static class VarPlan {
		CodebookFrequencies.Variable out = new CodebookFrequencies.Variable();
		boolean noColumn;			// No data yet, everything is missing
		String answered;
		boolean selectOne;
		ArrayList<String[]> choices;	// value and alias
		String min, max, mean, median, sd;
		String first, last;
	}

	public static FormQuery buildQuery(CodebookForm f, boolean isMain, String scope, ArrayList<CodebookVariable> vars,
			ArrayList<TableColumn> visible, HashMap<String, String> tableColumns, String tz) {

		FormQuery fq = new FormQuery();
		fq.rows = fq.add("count(*)");
		if(isMain && tableColumns.containsKey("_upload_time")) {
			fq.latest = fq.add("to_char(max(_upload_time) at time zone ?, 'YYYY-MM-DD HH24:MI')", tz);
		}

		for(CodebookVariable v : vars) {
			VarPlan vp = new VarPlan();
			vp.out.name = v.name;
			fq.vars.add(vp);

			if(v.columnName == null) {
				vp.noColumn = true;
				continue;
			}

			// The columns of this question that the user can see
			ArrayList<TableColumn> mine = new ArrayList<> ();
			if(visible != null) {
				for(TableColumn tc : visible) {
					if(v.name.equals(tc.question_name) || v.columnName.equals(tc.column_name)
							|| (tc.column_name != null && tc.column_name.startsWith(v.columnName + "__")
								&& v.name.equals(tc.question_name))) {
						if(tableColumns.containsKey(tc.column_name)) {
							mine.add(tc);
						}
					}
				}
			}
			boolean hasData = tableColumns.containsKey(v.columnName);
			if(!hasData) {
				for(String c : tableColumns.keySet()) {
					if(c.startsWith(v.columnName + "__")) {
						hasData = true;
					}
				}
			}
			if(mine.isEmpty()) {
				if(hasData) {
					vp.out.restricted = true;		// There is a column but the role does not show it
				} else {
					vp.noColumn = true;
				}
				continue;
			}

			String type = v.type == null ? "" : v.type;
			TableColumn single = null;
			for(TableColumn tc : mine) {
				if(tc.column_name.equals(v.columnName)) {
					single = tc;
				}
			}

			if(type.equals("select_multiple") && single == null) {
				// One column per choice holding 1 when it was selected
				StringBuilder any = new StringBuilder();
				vp.choices = new ArrayList<> ();
				for(TableColumn tc : mine) {
					String isSet = "cast(" + tc.column_name + " as text) = '1'";
					any.append(any.length() == 0 ? "" : " or ").append(isSet);
					String suffix = tc.column_name.substring(tc.column_name.lastIndexOf("__") + 2);
					vp.choices.add(new String[] {choiceValue(v, suffix), fq.add("count(*) filter (where " + isSet + ")")});
				}
				vp.answered = fq.add("count(*) filter (where " + any + ")");
				continue;
			}
			if(single == null) {
				vp.noColumn = true;
				continue;
			}

			String col = single.column_name;
			String dataType = tableColumns.get(col);
			if(dataType != null && dataType.equals("USER-DEFINED")) {
				vp.answered = fq.add("count(" + col + ")");			// Geometry
			} else {
				vp.answered = fq.add("count(nullif(cast(" + col + " as text), ''))");
			}

			if((type.equals("select_one") || type.equals("select_multiple")) && v.choices != null) {
				vp.choices = new ArrayList<> ();
				vp.selectOne = type.equals("select_one");
				for(CodebookChoice c : v.choices) {
					String expr = vp.selectOne
							? "count(*) filter (where cast(" + col + " as text) = ?)"
							: "count(*) filter (where position(' ' || ? || ' ' in ' ' || cast(" + col + " as text) || ' ') > 0)";
					vp.choices.add(new String[] {c.value, fq.add(expr, c.value)});
				}
			} else if(isNumeric(dataType)) {
				String num = "cast(" + col + " as double precision)";
				vp.min = fq.add("min(" + num + ")");
				vp.max = fq.add("max(" + num + ")");
				vp.mean = fq.add("avg(" + num + ")");
				vp.median = fq.add("percentile_cont(0.5) within group (order by " + num + ")");
				vp.sd = fq.add("stddev_samp(" + num + ")");
			} else if(dataType != null && dataType.startsWith("timestamp")) {
				vp.first = fq.add("to_char(min(" + col + ") at time zone ?, 'YYYY-MM-DD HH24:MI')", tz);
				vp.last = fq.add("to_char(max(" + col + ") at time zone ?, 'YYYY-MM-DD HH24:MI')", tz);
			} else if(dataType != null && (dataType.equals("date") || dataType.startsWith("time"))) {
				vp.first = fq.add("cast(min(" + col + ") as text)");
				vp.last = fq.add("cast(max(" + col + ") as text)");
			}
		}

		fq.sql = "select " + fq.select + scope;
		return fq;
	}

	private static boolean isNumeric(String dataType) {
		return dataType != null && (dataType.equals("integer") || dataType.equals("bigint") || dataType.equals("smallint")
				|| dataType.equals("double precision") || dataType.equals("real") || dataType.equals("numeric"));
	}

	/*
	 * The choice value for a select multiple column, which is named after the choice
	 */
	private static String choiceValue(CodebookVariable v, String suffix) {
		if(v.choices != null) {
			for(CodebookChoice c : v.choices) {
				if(suffix.equals(c.columnName) || suffix.equals(c.value)) {
					return c.value;
				}
			}
		}
		return suffix;
	}

	/*
	 * Read the figures for a form from its result row
	 */
	static void read(ResultSet rs, FormQuery fq, CodebookFrequencies.Form ff) throws Exception {
		ff.rows = rs.getLong(fq.rows);
		for(VarPlan vp : fq.vars) {
			CodebookFrequencies.Variable fv = vp.out;
			ff.variables.add(fv);
			if(fv.restricted) {
				continue;
			}
			if(vp.noColumn) {
				fv.answered = 0L;
				fv.missing = ff.rows;
				continue;
			}
			fv.answered = rs.getLong(vp.answered);
			fv.missing = ff.rows - fv.answered;
			if(vp.choices != null) {
				fv.choices = new ArrayList<> ();
				long listed = 0;
				for(String[] c : vp.choices) {
					CodebookFrequencies.Choice ch = new CodebookFrequencies.Choice();
					ch.value = c[0];
					ch.count = rs.getLong(c[1]);
					ch.percent = fv.answered > 0 ? round(100.0 * ch.count / fv.answered) : null;
					listed += ch.count;
					fv.choices.add(ch);
				}
				if(vp.selectOne) {
					fv.other = fv.answered - listed;
				}
			}
			fv.min = getDouble(rs, vp.min);
			fv.max = getDouble(rs, vp.max);
			fv.mean = round(getDouble(rs, vp.mean));
			fv.median = getDouble(rs, vp.median);
			fv.sd = round(getDouble(rs, vp.sd));
			fv.first = vp.first == null ? null : rs.getString(vp.first);
			fv.last = vp.last == null ? null : rs.getString(vp.last);
		}
	}

	private static Double getDouble(ResultSet rs, String alias) throws Exception {
		if(alias == null) {
			return null;
		}
		double d = rs.getDouble(alias);
		return rs.wasNull() ? null : d;
	}

	private static Double round(Double d) {
		return d == null ? null : Math.round(d * 100.0) / 100.0;
	}

	/*
	 * ------------------------------------------------------------------------------------------
	 * Hide counts from 1 to SMALL - 1
	 * Where a hidden count could be worked out from the others it is hidden too: a hidden answered
	 * hides missing, as they add up to the rows, and the choices of a select one and its other
	 * answers add up to the answered.  Statistics are only given when enough answered that no one
	 * answer shows.
	 */
	public static void hideSmall(CodebookFrequencies fr) {
		fr.records = hide(fr.records);
		if(fr.records == CodebookFrequencies.FEW) {
			fr.latest = null;		// The time of a record when there are only a few
		}
		for(CodebookFrequencies.Form ff : fr.forms) {
			ff.rows = hide(ff.rows);
			for(CodebookFrequencies.Variable fv : ff.variables) {
				if(fv.answered == null) {
					continue;
				}
				/*
				 * Missing is not about anyone's answer so it is shown, unless it would give away
				 * a hidden answered count
				 */
				long answered = fv.answered;
				if(isSmall(fv.answered)) {
					fv.answered = CodebookFrequencies.FEW;
					fv.missing = isSmall(fv.missing) ? CodebookFrequencies.FEW : CodebookFrequencies.HIDDEN;
				}
				if(answered < CodebookFrequencies.SMALL) {
					fv.min = fv.max = fv.mean = fv.median = fv.sd = null;
					fv.first = fv.last = null;
				}
				if(fv.choices != null) {
					int hidden = 0;
					for(CodebookFrequencies.Choice ch : fv.choices) {
						if(isSmall(ch.count)) {
							ch.count = CodebookFrequencies.FEW;
							ch.percent = null;
							hidden++;
						}
					}
					if(fv.other != null && isSmall(fv.other)) {
						fv.other = CodebookFrequencies.FEW;
						hidden++;
					}
					if(fv.other != null && hidden == 1 && fv.answered >= 0) {		// Not when answered is hidden too
						hideNextSmallest(fv);
					}
				}
			}
		}
	}

	/*
	 * A select one with only one hidden count: hide the smallest shown count as well, so that the
	 * hidden one cannot be found by taking the others from the answered
	 */
	private static void hideNextSmallest(CodebookFrequencies.Variable fv) {
		CodebookFrequencies.Choice smallest = null;
		for(CodebookFrequencies.Choice ch : fv.choices) {
			if(ch.count > 0 && (smallest == null || ch.count < smallest.count)) {
				smallest = ch;
			}
		}
		if(fv.other != null && fv.other > 0 && (smallest == null || fv.other < smallest.count)) {
			fv.other = CodebookFrequencies.HIDDEN;
		} else if(smallest != null) {
			smallest.count = CodebookFrequencies.HIDDEN;
			smallest.percent = null;
		} else {
			// Nothing else to hide, so the answered total gives it away
			fv.answered = CodebookFrequencies.HIDDEN;
			fv.missing = CodebookFrequencies.HIDDEN;
		}
	}

	private static boolean isSmall(Long n) {
		return n != null && n > 0 && n < CodebookFrequencies.SMALL;
	}

	private static long hide(long n) {
		return isSmall(n) ? CodebookFrequencies.FEW : n;
	}
}
