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

import java.util.ArrayList;
import java.util.List;
import java.util.ResourceBundle;
import java.util.regex.Pattern;

import org.smap.sdal.Utilities.ApplicationException;

/*
 * Decide which mapping a file is the template for
 */
public class TemplateMatcher {

	private static final int MAX_MATCH_LENGTH = 10000;		// Longest value a regex is tried against
	private final TimedPattern patterns = new TimedPattern();		// Rule patterns, each with a time limit

	private final ResourceBundle localisation;

	public TemplateMatcher(ResourceBundle l) {
		localisation = l;
	}

	/*
	 * The first rule the file fails, null if it passes them all
	 */
	public String failedRule(ReportFile file, ReportMapping m) {
		if(!m.fileType.equals(file.fileType)) {
			return localisation.getString("ing_wrong_type").replace("%s1", m.fileType);
		}
		if(m.definition == null || m.definition.identify == null || m.definition.identify.isEmpty()) {
			return localisation.getString("ing_no_rules");
		}
		for(ReportMapping.Rule r : m.definition.identify) {
			String v = null;
			String where;
			if(r.field != null) {
				v = file.getField(r.field);
				where = r.field;
			} else if(r.column != null) {
				where = r.column;
				List<List<String>> rows = file.getSheet(r.sheet);
				if(rows != null && !rows.isEmpty()) {
					String want = ReportFile.normaliseHeading(r.column);
					for(String h : rows.get(0)) {
						if(ReportFile.normaliseHeading(h).equals(want)) {
							v = h.trim();
							break;
						}
					}
				}
			} else {
				where = (r.sheet == null || ReportMapping.CSV.equals(file.fileType) ? "" : r.sheet + "!") + r.cell;
				v = file.getCell(r.sheet, r.cell);
			}
			if(v == null || v.length() == 0) {
				return localisation.getString("ing_rule_missing").replace("%s1", where);
			}
			if(r.equals != null && r.equals.trim().length() > 0 && !v.trim().equalsIgnoreCase(r.equals.trim())) {
				return localisation.getString("ing_rule_value").replace("%s1", where);
			}
			if(r.regex != null && r.regex.length() > 0) {
				String test = v.length() > MAX_MATCH_LENGTH ? v.substring(0, MAX_MATCH_LENGTH) : v;
				try {
					if(!patterns.find(r.regex, Pattern.CASE_INSENSITIVE, test)) {
						return localisation.getString("ing_rule_value").replace("%s1", where);
					}
				} catch (TimedPattern.TooSlowException e) {
					return localisation.getString("ing_regex_slow").replace("%s1", where);
				}
			}
		}
		return null;
	}

	/*
	 * The one active mapping, of the file's type, whose rules the file passes
	 */
	public ReportMapping identify(ReportFile file, List<ReportMapping> mappings) throws ApplicationException {
		ArrayList<ReportMapping> found = new ArrayList<> ();
		for(ReportMapping m : mappings) {
			if(m.active && m.fileType.equals(file.fileType) && failedRule(file, m) == null) {
				found.add(m);
			}
		}
		if(found.isEmpty()) {
			throw new ApplicationException(localisation.getString("ing_no_template"));
		} else if(found.size() > 1) {
			ArrayList<String> names = new ArrayList<> ();
			for(ReportMapping m : found) {
				names.add(m.name);
			}
			throw new ApplicationException(localisation.getString("ing_many_templates").replace("%s1", String.join(", ", names)));
		}
		return found.get(0);
	}
}
