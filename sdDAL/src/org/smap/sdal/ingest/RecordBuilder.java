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

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.regex.Pattern;

/*
 * Read the records of a report file for each of its mapping's surveys, check every value, and find the
 * record each one updates from its business key.  Nothing is written: this is the dry run that is shown
 * when a mapping is tested and that must find no errors before a file is applied
 */
public class RecordBuilder {

	private static final int MAX_TEXT = 10000;
	private static final DateTimeFormatter OUT_DATE_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSxxx");
	private static final DateTimeFormatter OUT_TIME = DateTimeFormatter.ofPattern("HH:mm:ss");
	private final TimedPattern patterns = new TimedPattern();		// Mapping patterns, each with a time limit
	private static final Pattern GROUPED_NUMBER = Pattern.compile("^[-+]?\\d{1,3}(,\\d{3})+(\\.\\d+)?$");

	private final ResourceBundle localisation;

	public RecordBuilder(ResourceBundle l) {
		localisation = l;
	}

	public IngestResult build(Connection sd, Connection cResults, int oId, ReportFile file, ReportMapping m) throws SQLException {

		IngestResult result = new IngestResult();
		result.mappingId = m.id;
		result.mappingName = m.name;
		result.mappingVersion = m.version;

		ZoneId zone = ZoneId.of("UTC");
		if(m.definition.timezone != null && m.definition.timezone.trim().length() > 0) {
			zone = ZoneId.of(m.definition.timezone.trim());
		}

		// Values used by every record
		HashMap<String, String> fileValues = new HashMap<> ();
		if(m.definition.values != null) {
			for(ReportMapping.FileValue fv : m.definition.values) {
				String v = ReportMapping.PDF.equals(file.fileType) ? file.getField(fv.field) : file.getCell(fv.sheet, fv.cell);
				fileValues.put(fv.name, v == null ? "" : v);
			}
		}

		for(ReportMapping.Target t : m.definition.targets) {
			TargetSurvey ts = TargetSurvey.get(sd, oId, t.survey);
			if(ts == null) {
				result.addError(t.survey, 0, null, localisation.getString("ing_no_survey"));
				continue;
			}
			buildTarget(sd, cResults, file, t, ts, fileValues, zone, result);
		}
		return result;
	}

	private void buildTarget(Connection sd, Connection cResults, ReportFile file, ReportMapping.Target t, TargetSurvey ts,
			HashMap<String, String> fileValues, ZoneId zone, IngestResult result) throws SQLException {

		ArrayList<IngestResult.Record> records = new ArrayList<> ();
		boolean isPdf = ReportMapping.PDF.equals(file.fileType);

		if(t.rows == null) {
			IngestResult.Record r = buildRecord(sd, file, t, ts, fileValues, zone, result, null, null, -1, 0, null);
			if(r != null) {
				records.add(r);
			}

		} else if(isPdf) {
			int to = Math.min(t.rows.to, t.rows.from + 1000);
			for(int n = t.rows.from; n <= to; n++) {
				boolean any = false;
				for(ReportMapping.Field f : t.fields) {
					if(f.field != null && f.field.contains("{n}")) {
						String v = file.getField(f.field.replace("{n}", String.valueOf(n)));
						if(v != null && v.length() > 0) {
							any = true;
							break;
						}
					}
				}
				if(!any) {
					break;
				}
				IngestResult.Record r = buildRecord(sd, file, t, ts, fileValues, zone, result, null, null, -1, n, String.valueOf(n));
				if(r != null) {
					records.add(r);
				}
			}

		} else {
			List<List<String>> rows = file.getSheet(t.rows.sheet);
			if(rows == null) {
				result.addError(ts.name, 0, t.rows.sheet, localisation.getString("ing_no_sheet"));
				return;
			}
			int headerIdx = Math.max(t.rows.headerRow, 1) - 1;
			if(headerIdx >= rows.size()) {
				result.addError(ts.name, headerIdx + 1, null, localisation.getString("ing_no_header"));
				return;
			}

			// Find the column of each heading
			HashMap<String, Integer> headings = new HashMap<> ();
			List<String> header = rows.get(headerIdx);
			for(int i = 0; i < header.size(); i++) {
				String h = ReportFile.normaliseHeading(header.get(i));
				if(h.length() > 0 && !headings.containsKey(h)) {
					headings.put(h, i);
				}
			}
			ArrayList<Integer> rowCols = new ArrayList<> ();
			boolean missing = false;
			for(ReportMapping.Field f : t.fields) {
				if(f.column != null) {
					Integer col = headings.get(ReportFile.normaliseHeading(f.column));
					if(col == null) {
						result.addError(ts.name, headerIdx + 1, f.column, localisation.getString("ing_no_column"));
						missing = true;
					} else {
						rowCols.add(col);
					}
				}
			}
			if(missing) {
				return;
			}

			int first = t.rows.firstRow > 0 ? t.rows.firstRow - 1 : headerIdx + 1;
			int last = t.rows.lastRow > 0 ? Math.min(t.rows.lastRow - 1, rows.size() - 1) : rows.size() - 1;
			boolean skipBlank = "end".equals(t.rows.stop);
			for(int i = first; i <= last; i++) {
				boolean blank = true;
				for(int col : rowCols) {
					if(ReportFile.getValue(rows, i, col).length() > 0) {
						blank = false;
						break;
					}
				}
				if(blank) {
					if(skipBlank) {
						continue;
					}
					break;
				}
				IngestResult.Record r = buildRecord(sd, file, t, ts, fileValues, zone, result, rows, headings, i, i + 1, null);
				if(r != null) {
					records.add(r);
				}
			}
		}

		// A key can only appear once in a file
		HashMap<String, Integer> keys = new HashMap<> ();
		ArrayList<IngestResult.Record> unique = new ArrayList<> ();
		for(IngestResult.Record r : records) {
			Integer other = keys.get(r.key);
			if(other != null) {
				result.addError(ts.name, r.row, String.join(", ", t.key),
						localisation.getString("ing_dup_key").replace("%s1", r.key).replace("%s2", String.valueOf(other)));
			} else {
				keys.put(r.key, r.row);
				unique.add(r);
			}
		}

		findExisting(cResults, t, ts, unique, result);
		result.records.addAll(unique);
	}

	/*
	 * One record, null if any of its values has an error.  rowIdx is the row in the sheet counting from 0, -1 for none
	 */
	private IngestResult.Record buildRecord(Connection sd, ReportFile file, ReportMapping.Target t, TargetSurvey ts,
			HashMap<String, String> fileValues, ZoneId zone, IngestResult result,
			List<List<String>> rows, HashMap<String, Integer> headings, int rowIdx, int rowLabel, String n) throws SQLException {

		IngestResult.Record r = new IngestResult.Record();
		r.survey = ts.ident;
		r.surveyName = ts.name;
		r.sId = ts.sId;
		r.row = rowLabel;
		boolean ok = true;

		for(ReportMapping.Field f : t.fields) {
			String raw;
			String where;
			if(f.column != null) {
				where = f.column;
				Integer col = headings == null ? null : headings.get(ReportFile.normaliseHeading(f.column));
				raw = col == null ? "" : ReportFile.getValue(rows, rowIdx, col);
			} else if(f.cell != null) {
				String sheet = f.sheet != null ? f.sheet : (t.rows != null ? t.rows.sheet : null);
				where = f.cell;
				raw = file.getCell(sheet, f.cell);
			} else if(f.value != null) {
				where = f.value;
				raw = fileValues.get(f.value);
			} else if(f.field != null) {
				String name = n == null ? f.field : f.field.replace("{n}", n);
				where = name;
				raw = file.getField(name);
			} else {
				where = f.question;
				raw = f.constant;
			}
			raw = raw == null ? "" : raw.trim();

			if(raw.length() == 0) {
				if(f.required || t.key.contains(f.question)) {
					result.addError(ts.name, rowLabel, where, localisation.getString("ing_required").replace("%s1", f.question));
					ok = false;
				}
				continue;		// Blank values are left out, so an update keeps what the record has
			}

			TargetSurvey.Question q = ts.questions.get(f.question);
			if(q == null) {
				result.addError(ts.name, rowLabel, where, localisation.getString("ing_no_question").replace("%s1", f.question));
				ok = false;
				continue;
			}
			try {
				String v = convert(sd, ts, q, f, raw, zone);
				r.values.put(q.name, v);
			} catch (ValueException e) {
				result.addError(ts.name, rowLabel, where, e.getMessage());
				ok = false;
			}
		}

		if(!ok) {
			return null;
		}
		ArrayList<String> keyValues = new ArrayList<> ();
		for(String k : t.key) {
			keyValues.add(r.values.get(k));
		}
		r.key = String.join(" | ", keyValues);
		return r;
	}

	/*
	 * Find the record with each key.  None: a new record.  One: it is updated.  More than one: an error
	 */
	private void findExisting(Connection cResults, ReportMapping.Target t, TargetSurvey ts,
			ArrayList<IngestResult.Record> records, IngestResult result) throws SQLException {

		HashMap<String, Boolean> cols = ts.getTableColumns(cResults);
		boolean canMatch = !cols.isEmpty() && cols.containsKey("instanceid");
		ArrayList<TargetSurvey.Question> keyQuestions = new ArrayList<> ();
		for(String k : t.key) {
			TargetSurvey.Question q = ts.questions.get(k);
			if(q == null || !cols.containsKey(q.column)) {
				canMatch = false;		// No record can have a value for a column that does not exist yet
			}
			keyQuestions.add(q);
		}

		if(!canMatch) {
			result.creates += records.size();
			return;
		}

		StringBuilder sql = new StringBuilder("select instanceid from \"").append(ts.tableName).append("\" where ");
		for(int i = 0; i < keyQuestions.size(); i++) {
			if(i > 0) {
				sql.append(" and ");
			}
			sql.append("\"").append(keyQuestions.get(i).column).append("\" = ?");
		}
		if(cols.containsKey("_bad")) {
			sql.append(" and not _bad");
		}
		sql.append(" limit 2");

		try (PreparedStatement pstmt = cResults.prepareStatement(sql.toString())) {
			for(IngestResult.Record r : records) {
				for(int i = 0; i < keyQuestions.size(); i++) {
					TargetSurvey.Question q = keyQuestions.get(i);
					bind(pstmt, i + 1, q.type, r.values.get(q.name));
				}
				ResultSet rs = pstmt.executeQuery();
				ArrayList<String> found = new ArrayList<> ();
				while(rs.next()) {
					found.add(rs.getString(1));
				}
				if(found.size() > 1) {
					result.addError(ts.name, r.row, String.join(", ", t.key),
							localisation.getString("ing_key_many").replace("%s1", r.key));
				} else if(found.size() == 1) {
					r.existingInstanceId = found.get(0);
					result.updates++;
				} else {
					result.creates++;
				}
			}
		}
	}

	private void bind(PreparedStatement pstmt, int idx, String type, String v) throws SQLException {
		if("int".equals(type)) {
			pstmt.setLong(idx, Long.parseLong(v));
		} else if("decimal".equals(type) || "range".equals(type)) {
			pstmt.setBigDecimal(idx, new BigDecimal(v));
		} else if("date".equals(type)) {
			pstmt.setDate(idx, java.sql.Date.valueOf(LocalDate.parse(v)));
		} else if("dateTime".equals(type)) {
			pstmt.setTimestamp(idx, Timestamp.from(OffsetDateTime.parse(v, OUT_DATE_TIME).toInstant()));
		} else if("time".equals(type)) {
			pstmt.setTime(idx, java.sql.Time.valueOf(LocalTime.parse(v)));
		} else {
			pstmt.setString(idx, v);
		}
	}

	/*
	 * The value as it is written in a submission, or an exception with the reason it cannot be
	 */
	private String convert(Connection sd, TargetSurvey ts, TargetSurvey.Question q, ReportMapping.Field f,
			String raw, ZoneId zone) throws ValueException, SQLException {

		if(f.regex != null && f.regex.length() > 0) {
			String test = raw.length() > MAX_TEXT ? raw.substring(0, MAX_TEXT) : raw;
			boolean ok;
			try {
				ok = patterns.matches(f.regex, 0, test);
			} catch (TimedPattern.TooSlowException e) {
				throw new ValueException(localisation.getString("ing_regex_slow").replace("%s1", q.name));
			}
			if(!ok) {
				throw new ValueException(localisation.getString("ing_pattern").replace("%s1", raw));
			}
		}

		String type = q.type;
		if("int".equals(type) || "decimal".equals(type) || "range".equals(type)) {
			String n = raw.replace(" ", "");
			if(GROUPED_NUMBER.matcher(n).matches()) {
				n = n.replace(",", "");
			}
			BigDecimal d;
			try {
				d = new BigDecimal(n);
			} catch (NumberFormatException e) {
				throw new ValueException(localisation.getString("ing_not_number").replace("%s1", raw));
			}
			if("int".equals(type)) {
				try {
					d = new BigDecimal(d.toBigIntegerExact());
				} catch (ArithmeticException e) {
					throw new ValueException(localisation.getString("ing_not_whole").replace("%s1", raw));
				}
				try {
					d.intValueExact();		// Whole number questions are stored as integers
				} catch (ArithmeticException e) {
					throw new ValueException(localisation.getString("ing_int_range").replace("%s1", raw));
				}
			}
			if(f.min != null && d.compareTo(BigDecimal.valueOf(f.min)) < 0) {
				throw new ValueException(localisation.getString("ing_min").replace("%s1", raw).replace("%s2", plain(f.min)));
			}
			if(f.max != null && d.compareTo(BigDecimal.valueOf(f.max)) > 0) {
				throw new ValueException(localisation.getString("ing_max").replace("%s1", raw).replace("%s2", plain(f.max)));
			}
			return d.stripTrailingZeros().toPlainString();

		} else if("date".equals(type)) {
			return toDateTime(raw, f.format).toLocalDate().toString();

		} else if("dateTime".equals(type)) {
			try {
				return OffsetDateTime.parse(raw).format(OUT_DATE_TIME);		// Already has an offset
			} catch (Exception e) {
				return toDateTime(raw, f.format).atZone(zone).format(OUT_DATE_TIME);
			}

		} else if("time".equals(type)) {
			try {
				String tm = raw.indexOf('T') > 0 ? raw.substring(raw.indexOf('T') + 1) : raw;
				return LocalTime.parse(tm).format(OUT_TIME);
			} catch (Exception e) {
				throw new ValueException(localisation.getString("ing_not_time").replace("%s1", raw));
			}

		} else if("select1".equals(type)) {
			return choice(sd, ts, q, raw);

		} else if("select".equals(type)) {
			String [] parts = raw.contains(",") || raw.contains(";") ? raw.split("[,;]") : raw.split("\\s+");
			ArrayList<String> values = new ArrayList<> ();
			for(String p : parts) {
				if(p.trim().length() > 0) {
					String v = choice(sd, ts, q, p.trim());
					if(!values.contains(v)) {
						values.add(v);
					}
				}
			}
			return String.join(" ", values);
		}

		if(raw.length() > MAX_TEXT) {
			throw new ValueException(localisation.getString("ing_too_long"));
		}
		return raw;
	}

	/*
	 * A choice's value from its value or its label
	 */
	private String choice(Connection sd, TargetSurvey ts, TargetSurvey.Question q, String raw) throws ValueException, SQLException {
		List<String []> choices = ts.getChoices(sd, q);
		if(choices.isEmpty()) {
			return raw;		// Choices from a file or another survey, they cannot be checked here
		}
		for(String [] c : choices) {
			if(raw.equals(c[0])) {
				return c[0];
			}
		}
		for(String [] c : choices) {
			if(raw.equalsIgnoreCase(c[0]) || (c[1] != null && raw.equalsIgnoreCase(c[1].trim()))) {
				return c[0];
			}
		}
		throw new ValueException(localisation.getString("ing_not_choice").replace("%s1", raw));
	}

	/*
	 * A date or date time.  With a pattern: parts it does not have are the start of the period, so MMM-yy is the first of the month
	 */
	private LocalDateTime toDateTime(String raw, String format) throws ValueException {
		try {
			if(format != null && format.trim().length() > 0) {
				DateTimeFormatter fmt = new DateTimeFormatterBuilder()
						.parseCaseInsensitive()
						.appendPattern(format.trim().replace('y', 'u'))		// Strict resolution needs u (year) rather than y (year of era)
						.parseDefaulting(ChronoField.DAY_OF_MONTH, 1)
						.parseDefaulting(ChronoField.HOUR_OF_DAY, 0)
						.parseDefaulting(ChronoField.MINUTE_OF_HOUR, 0)
						.parseDefaulting(ChronoField.SECOND_OF_MINUTE, 0)
						.toFormatter(Locale.ENGLISH)
						.withResolverStyle(ResolverStyle.STRICT);		// 31/02 is an error, not the 28th
				return LocalDateTime.parse(raw, fmt);
			}
			String s = raw.replace(' ', 'T');
			if(s.length() == 10) {
				return LocalDate.parse(s).atStartOfDay();
			}
			if(s.length() == 16) {
				s = s + ":00";
			}
			return LocalDateTime.parse(s);
		} catch (Exception e) {
			throw new ValueException(localisation.getString("ing_not_date").replace("%s1", raw));
		}
	}

	private String plain(Double d) {
		return BigDecimal.valueOf(d).stripTrailingZeros().toPlainString();
	}

	static class ValueException extends Exception {
		private static final long serialVersionUID = 1L;
		ValueException(String msg) {
			super(msg);
		}
	}
}
