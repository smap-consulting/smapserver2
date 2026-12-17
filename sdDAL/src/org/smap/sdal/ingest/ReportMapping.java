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

/*
 * A mapping from a report file (xlsx, csv or the fields of a fillable pdf) to the questions of one or more surveys
 */
public class ReportMapping {

	public static final String XLSX = "xlsx";
	public static final String CSV = "csv";
	public static final String PDF = "pdf";

	public int id;
	public String name;
	public String fileType;
	public int version;
	public boolean active = true;
	public String changedBy;
	public String changedTs;
	public Definition definition;

	public ArrayList<String> problems;		// Set when listed: why the mapping cannot be used now, for example a deleted question

	public static class Definition {
		public ArrayList<Rule> identify = new ArrayList<> ();
		public ArrayList<FileValue> values = new ArrayList<> ();
		public ArrayList<Target> targets = new ArrayList<> ();
		public String timezone;				// For date times in the file that have no offset, default UTC
	}

	/*
	 * A test that a file is this mapping's template.  Every rule must pass
	 * xlsx: sheet and cell.  csv: column (a heading in the first row), or cell.  pdf: field
	 * equals and regex are optional, with neither the cell, column or field only has to be present and not blank
	 */
	public static class Rule {
		public String sheet;
		public String cell;
		public String column;
		public String field;
		public String equals;		// Case insensitive, surrounding white space ignored
		public String regex;
	}

	/*
	 * A single value in the file used by every record, for example the report month
	 */
	public static class FileValue {
		public String name;
		public String sheet;
		public String cell;
		public String field;
	}

	/*
	 * The records for one survey
	 */
	public static class Target {
		public String survey;					// Survey ident
		public ArrayList<String> key = new ArrayList<> ();	// Questions that identify a record, mandatory
		public Rows rows;						// Null for one record per file
		public ArrayList<Field> fields = new ArrayList<> ();
	}

	/*
	 * Where the rows are.  Row numbers count from 1 as in a spreadsheet.
	 * For a pdf, fields named with {n} are read for n = from to to, stopping at the first n with none of them filled
	 */
	public static class Rows {
		public String sheet;
		public int headerRow = 1;
		public int firstRow;				// Default the row after the header
		public int lastRow;					// Default no limit
		public String stop;					// "blank" (default) stop at the first blank row, "end" skip blank rows to the end
		public int from = 1;				// pdf
		public int to = 200;				// pdf
	}

	/*
	 * Where a question's value comes from, exactly one of column, cell, value, field or constant, and the checks on it
	 */
	public static class Field {
		public String question;
		public String column;				// Heading of a column in the header row
		public String sheet;				// For cell, default the rows' sheet
		public String cell;
		public String value;				// Name of a file value
		public String field;				// Pdf field, can include {n}
		public String constant;
		public String format;				// Date pattern for text dates, for example dd/MM/yyyy or MMM-yy
		public boolean required;
		public Double min;
		public Double max;
		public String regex;
	}
}
