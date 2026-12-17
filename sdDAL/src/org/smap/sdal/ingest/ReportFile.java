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
import java.util.LinkedHashMap;
import java.util.List;

import org.apache.poi.ss.util.CellReference;

/*
 * The contents of a report file as text: the sheets of a spreadsheet (a csv file is one sheet) or the fields of a pdf form
 * Rows and columns count from 0 here, mappings count rows from 1 and name cells as in a spreadsheet, for example B3
 */
public class ReportFile {

	public String fileType;
	public LinkedHashMap<String, List<List<String>>> sheets = new LinkedHashMap<> ();
	public LinkedHashMap<String, String> fields = new LinkedHashMap<> ();

	public ReportFile(String fileType) {
		this.fileType = fileType;
	}

	/*
	 * The rows of a sheet.  A csv file has one sheet whatever name is asked for.  Null if there is no such sheet
	 */
	public List<List<String>> getSheet(String sheet) {
		if(ReportMapping.CSV.equals(fileType) || sheet == null || sheet.trim().length() == 0) {
			return sheets.isEmpty() ? null : sheets.values().iterator().next();		// The first sheet
		}
		List<List<String>> rows = sheets.get(sheet);
		if(rows == null) {
			for(String name : sheets.keySet()) {		// Sheet names in Excel are not case sensitive
				if(name.equalsIgnoreCase(sheet.trim())) {
					return sheets.get(name);
				}
			}
		}
		return rows;
	}

	public boolean hasSheet(String sheet) {
		return getSheet(sheet) != null;
	}

	/*
	 * The value of a cell, for example B3, empty if blank, null if the reference is not valid or the sheet does not exist
	 */
	public String getCell(String sheet, String ref) {
		List<List<String>> rows = getSheet(sheet);
		if(rows == null || ref == null) {
			return null;
		}
		CellReference cr;
		try {
			cr = new CellReference(ref.trim().toUpperCase());
		} catch (Exception e) {
			return null;
		}
		if(cr.getRow() < 0 || cr.getCol() < 0) {
			return null;
		}
		return getValue(rows, cr.getRow(), cr.getCol());
	}

	/*
	 * Value at a row and column, counting from 0, empty if blank
	 */
	public static String getValue(List<List<String>> rows, int row, int col) {
		if(row < 0 || row >= rows.size()) {
			return "";
		}
		List<String> r = rows.get(row);
		if(r == null || col < 0 || col >= r.size()) {
			return "";
		}
		String v = r.get(col);
		return v == null ? "" : v.trim();
	}

	/*
	 * The value of a pdf field, empty if blank, null if the form has no such field
	 */
	public String getField(String name) {
		if(name == null) {
			return null;
		}
		String v = fields.get(name);
		return v == null ? (fields.containsKey(name) ? "" : null) : v.trim();
	}

	public static boolean validCellRef(String ref) {
		if(ref == null || !ref.trim().matches("(?i)[A-Z]{1,3}[0-9]{1,7}")) {
			return false;
		}
		CellReference cr = new CellReference(ref.trim().toUpperCase());
		return cr.getRow() >= 0 && cr.getCol() >= 0;
	}

	/*
	 * Headings compare ignoring case and differences in white space
	 */
	public static String normaliseHeading(String h) {
		return h == null ? "" : h.trim().replaceAll("\\s+", " ").toLowerCase();
	}

	/*
	 * Make sure a sheet has a list for a row, counting from 0
	 */
	static List<String> ensureRow(List<List<String>> rows, int row) {
		while(rows.size() <= row) {
			rows.add(new ArrayList<String> ());
		}
		return rows.get(row);
	}
}
