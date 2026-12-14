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

import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;

import org.apache.poi.openxml4j.opc.OPCPackage;
import org.apache.poi.openxml4j.opc.PackageAccess;
import org.apache.poi.ss.usermodel.DataFormatter;
import org.apache.poi.ss.usermodel.DateUtil;
import org.apache.poi.ss.util.CellReference;
import org.apache.poi.util.XMLHelper;
import org.apache.poi.xssf.eventusermodel.ReadOnlySharedStringsTable;
import org.apache.poi.xssf.eventusermodel.XSSFReader;
import org.apache.poi.xssf.eventusermodel.XSSFSheetXMLHandler;
import org.apache.poi.xssf.eventusermodel.XSSFSheetXMLHandler.SheetContentsHandler;
import org.apache.poi.xssf.model.StylesTable;
import org.apache.poi.xssf.usermodel.XSSFComment;
import org.smap.sdal.Utilities.ApplicationException;
import org.xml.sax.InputSource;
import org.xml.sax.XMLReader;

import com.itextpdf.text.pdf.AcroFields;
import com.itextpdf.text.pdf.PdfReader;
import com.opencsv.CSVReader;

/*
 * Read a report file into text.  The file is read as a stream and reading stops at the limits so that
 * a very large or crafted file cannot use up the server's memory
 */
public class ReportFileReader {

	public static final long MAX_FILE_SIZE = 20 * 1024 * 1024;
	public static final int MAX_ROWS = 100000;		// All sheets together
	public static final int MAX_COLUMNS = 500;
	public static final int MAX_CELLS = 2000000;
	public static final int MAX_FIELDS = 5000;

	private final ResourceBundle localisation;
	private int rowCount = 0;
	private int cellCount = 0;

	public ReportFileReader(ResourceBundle l) {
		localisation = l;
	}

	/*
	 * The file type from a file name, null if it is not one that can be read
	 */
	public static String getFileType(String fileName) {
		if(fileName != null) {
			String n = fileName.toLowerCase().trim();
			if(n.endsWith(".xlsx")) {
				return ReportMapping.XLSX;
			} else if(n.endsWith(".csv")) {
				return ReportMapping.CSV;
			} else if(n.endsWith(".pdf")) {
				return ReportMapping.PDF;
			}
		}
		return null;
	}

	public ReportFile read(File file, String fileType) throws ApplicationException {
		if(file.length() > MAX_FILE_SIZE) {
			throw new ApplicationException(localisation.getString("ing_too_big").replace("%s1", String.valueOf(MAX_FILE_SIZE / (1024 * 1024))));
		}
		rowCount = 0;
		cellCount = 0;
		try {
			if(ReportMapping.XLSX.equals(fileType)) {
				return readXlsx(file);
			} else if(ReportMapping.CSV.equals(fileType)) {
				return readCsv(file);
			} else if(ReportMapping.PDF.equals(fileType)) {
				return readPdf(file);
			}
		} catch (ApplicationException e) {
			throw e;
		} catch (Exception e) {
			for(Throwable t = e; t != null; t = t.getCause()) {
				if(t instanceof LimitException) {
					throw new ApplicationException(t.getMessage());
				}
			}
			throw new ApplicationException(localisation.getString("ing_unreadable").replace("%s1", fileType));
		}
		throw new ApplicationException(localisation.getString("ing_type"));
	}

	/*
	 * Excel: values as text.  Formulas give their saved result.  Dates become yyyy-MM-dd, times HH:mm:ss and
	 * date times yyyy-MM-ddTHH:mm:ss.  Other numbers are written in full, without the cell's display format
	 */
	private ReportFile readXlsx(File file) throws Exception {
		ReportFile rf = new ReportFile(ReportMapping.XLSX);
		try (OPCPackage pkg = OPCPackage.open(file, PackageAccess.READ)) {
			ReadOnlySharedStringsTable strings = new ReadOnlySharedStringsTable(pkg);
			XSSFReader reader = new XSSFReader(pkg);
			StylesTable styles = reader.getStylesTable();
			XSSFReader.SheetIterator iter = (XSSFReader.SheetIterator) reader.getSheetsData();
			while(iter.hasNext()) {
				try (InputStream stream = iter.next()) {
					String name = iter.getSheetName();
					List<List<String>> rows = new ArrayList<> ();
					rf.sheets.put(name, rows);
					XMLReader parser = XMLHelper.newXMLReader();
					parser.setContentHandler(new XSSFSheetXMLHandler(styles, null, strings,
							new SheetHandler(rows), new ValueFormatter(), false));
					parser.parse(new InputSource(stream));
				}
			}
		}
		return rf;
	}

	private ReportFile readCsv(File file) throws Exception {
		ReportFile rf = new ReportFile(ReportMapping.CSV);
		List<List<String>> rows = new ArrayList<> ();
		rf.sheets.put("", rows);
		try (Reader r = new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8);
				CSVReader csv = new CSVReader(r)) {
			String [] line;
			while((line = csv.readNext()) != null) {
				countRow(line.length);
				List<String> row = new ArrayList<> ();
				for(String v : line) {
					row.add(v);
				}
				if(rows.isEmpty() && row.size() > 0 && row.get(0) != null && row.get(0).startsWith("﻿")) {
					row.set(0, row.get(0).substring(1));		// Byte order mark
				}
				rows.add(row);
			}
		}
		return rf;
	}

	/*
	 * Fillable form fields only.  The text of a pdf is not read
	 */
	private ReportFile readPdf(File file) throws Exception {
		ReportFile rf = new ReportFile(ReportMapping.PDF);
		PdfReader reader = null;
		try {
			reader = new PdfReader(file.getAbsolutePath());
			AcroFields af = reader.getAcroFields();
			if(af != null) {
				for(Map.Entry<String, AcroFields.Item> e : af.getFields().entrySet()) {
					if(rf.fields.size() >= MAX_FIELDS) {
						throw new ApplicationException(localisation.getString("ing_too_many"));
					}
					String name = e.getKey();
					rf.fields.put(name, af.getField(name));
				}
			}
		} finally {
			if(reader != null) {
				reader.close();
			}
		}
		if(rf.fields.isEmpty()) {
			throw new ApplicationException(localisation.getString("ing_no_fields"));
		}
		return rf;
	}

	private void countRow(int cells) throws ApplicationException {
		rowCount++;
		cellCount += cells;
		if(rowCount > MAX_ROWS || cells > MAX_COLUMNS || cellCount > MAX_CELLS) {
			throw new ApplicationException(localisation.getString("ing_too_many"));
		}
	}

	/*
	 * Collect the cells of a sheet.  Stops (with an unchecked exception carrying the message) at the limits
	 */
	private class SheetHandler implements SheetContentsHandler {
		private final List<List<String>> rows;
		private List<String> current;

		SheetHandler(List<List<String>> rows) {
			this.rows = rows;
		}

		@Override
		public void startRow(int rowNum) {
			current = ReportFile.ensureRow(rows, rowNum);
		}

		@Override
		public void endRow(int rowNum) {
			try {
				countRow(current.size());
			} catch (ApplicationException e) {
				throw new LimitException(e.getMessage());
			}
		}

		@Override
		public void cell(String cellReference, String value, XSSFComment comment) {
			if(cellReference == null || current == null) {
				return;
			}
			int col = new CellReference(cellReference).getCol();
			if(col >= MAX_COLUMNS) {
				throw new LimitException(localisation.getString("ing_too_many"));
			}
			while(current.size() < col) {
				current.add("");
			}
			current.add(value);
		}
	}

	static class LimitException extends RuntimeException {
		private static final long serialVersionUID = 1L;
		LimitException(String msg) {
			super(msg);
		}
	}

	/*
	 * Numbers in full and dates in ISO format, rather than as they are displayed
	 */
	private static class ValueFormatter extends DataFormatter {
		private static final DateTimeFormatter DATE = DateTimeFormatter.ofPattern("yyyy-MM-dd");
		private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");
		private static final DateTimeFormatter DATE_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

		@Override
		public String formatRawCellContents(double value, int formatIndex, String formatString, boolean use1904Windowing) {
			if(formatString != null && DateUtil.isADateFormat(formatIndex, formatString) && DateUtil.isValidExcelDate(value)) {
				LocalDateTime dt = DateUtil.getLocalDateTime(value, use1904Windowing, true);
				if(value < 1) {
					return dt.format(TIME);
				} else if(value == Math.floor(value)) {
					return dt.format(DATE);
				}
				return dt.format(DATE_TIME);
			}
			return BigDecimal.valueOf(value).stripTrailingZeros().toPlainString();
		}
	}
}
