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

/*
 * The records read from a report file, and every error found, before anything is written
 */
public class IngestResult {

	public static final int MAX_ERRORS = 1000;

	public int mappingId;
	public String mappingName;
	public int mappingVersion;
	public ArrayList<Record> records = new ArrayList<> ();
	public ArrayList<IngestError> errors = new ArrayList<> ();
	public boolean errorsTruncated;
	public int creates;
	public int updates;

	public static class Record {
		public String survey;				// Ident
		public String surveyName;
		public int sId;
		public int row;						// Spreadsheet row counting from 1, pdf row number, 0 for one record per file
		public LinkedHashMap<String, String> values = new LinkedHashMap<> ();	// Question name to value, blank values left out
		public String key;					// Key values for messages
		public String existingInstanceId;	// The record this updates, null to create a record
	}

	public static class IngestError {
		public String survey;
		public int row;
		public String column;				// Heading, cell, field or question
		public String message;

		IngestError(String survey, int row, String column, String message) {
			this.survey = survey;
			this.row = row;
			this.column = column;
			this.message = message;
		}
	}

	public boolean hasErrors() {
		return !errors.isEmpty();
	}

	public void addError(String survey, int row, String column, String message) {
		if(errors.size() < MAX_ERRORS) {
			errors.add(new IngestError(survey, row, column, message));
		} else {
			errorsTruncated = true;
		}
	}
}
