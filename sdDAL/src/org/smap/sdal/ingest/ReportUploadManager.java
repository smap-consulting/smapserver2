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
import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.UUID;
import java.util.logging.Logger;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

/*
 * Report files sent to be applied, and what happened to them
 */
public class ReportUploadManager {

	private static Logger log = Logger.getLogger(ReportUploadManager.class.getName());

	public static final String SOURCE_UPLOAD = "upload";
	public static final String SOURCE_EMAIL = "email";

	public static final int MAX_LIST = 500;
	private static final String FOLDER = "uploadedReports";
	private static final int PURGE_BATCH = 500;

	/*
	 * A report file.  errors is only set when a single file is asked for
	 */
	public static class ReportUpload {
		public int id;
		public int mappingId;
		public String mappingName;
		public int mappingVersion;
		public String source;
		public String user;
		public String fileName;
		public String fileType;
		public String uploadTime;		// UTC, ISO 8601
		public String processedTime;
		public String status;
		public int created;
		public int updated;
		public int errorCount;
		public ArrayList<IngestResult.IngestError> errors;
		public boolean fileKept;		// False once the file has gone, see purgeFiles
		public transient String filePath;
	}

	private static final String TIME_FORMAT = "'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'";

	private static final String SELECT = "select u.id, u.mapping_id, "
			+ "coalesce(m.name, u.mapping_snapshot::json->>'name') as mapping_name, "
			+ "u.mapping_version, u.source, u.user_name, u.file_name, u.file_path, "
			+ "to_char(u.upload_time at time zone 'UTC', " + TIME_FORMAT + ") as upload_time, "
			+ "to_char(u.processed_time at time zone 'UTC', " + TIME_FORMAT + ") as processed_time, "
			+ "u.status, u.created, u.updated, "
			+ "case when u.errors is null then 0 else json_array_length(u.errors::json) end as error_count, "
			+ "u.errors "
			+ "from report_upload u "
			+ "left outer join report_mapping m on m.id = u.mapping_id and m.o_id = u.o_id ";

	/*
	 * Where a file is kept.  The name it was sent with is only recorded, never used in the path
	 */
	public static File newFilePath(String basePath, int oId, String fileType) {
		return new File(orgFolder(basePath, oId), UUID.randomUUID() + "." + fileType);
	}

	/*
	 * The folder holding an organisation's report files, removed with the organisation
	 */
	public static File orgFolder(String basePath, int oId) {
		return new File(basePath + "/" + FOLDER + "/" + oId);
	}

	/*
	 * Delete the files of finished uploads sent more than keepDays ago, never when keepDays is 0.
	 * The record of each upload stays, without its file.  Returns the number of files removed
	 */
	public int purgeFiles(Connection sd, int keepDays) throws SQLException {
		if(keepDays <= 0) {
			return 0;
		}
		String sqlGet = "select id, file_path from report_upload "
				+ "where file_path is not null "
				+ "and status in ('success', 'failed') "
				+ "and upload_time < now() - make_interval(days => ?) "
				+ "and id > ? "
				+ "order by id limit " + PURGE_BATCH;
		String sqlClear = "update report_upload set file_path = null where id = ?";

		int count = 0;
		int lastId = 0;
		try (PreparedStatement pstmtGet = sd.prepareStatement(sqlGet);
				PreparedStatement pstmtClear = sd.prepareStatement(sqlClear)) {
			int rows;
			do {
				rows = 0;
				pstmtGet.setInt(1, keepDays);
				pstmtGet.setInt(2, lastId);
				ResultSet rs = pstmtGet.executeQuery();
				while(rs.next()) {
					rows++;
					lastId = rs.getInt("id");
					File f = new File(rs.getString("file_path"));
					if(f.exists() && !(inReportFolder(f) && f.delete())) {
						log.info("Report file not removed: " + lastId);
						continue;
					}
					pstmtClear.setInt(1, lastId);
					pstmtClear.executeUpdate();
					count++;
				}
			} while(rows >= PURGE_BATCH);
		}
		return count;
	}

	/*
	 * Only files in an organisation's report folder are deleted
	 */
	private boolean inReportFolder(File f) {
		File orgDir = f.getParentFile();
		return orgDir != null && orgDir.getParentFile() != null && FOLDER.equals(orgDir.getParentFile().getName());
	}

	/*
	 * Queue a file to be applied.  mappingId is 0 for the file to be matched to a mapping by its rules
	 */
	public int create(Connection sd, int oId, String user, String source, String fileName, String filePath,
			int mappingId) throws SQLException {
		String sql = "insert into report_upload (o_id, mapping_id, source, user_name, file_name, file_path, "
				+ "upload_time, status) "
				+ "values (?, ?, ?, ?, ?, ?, now(), 'queued') "
				+ "returning id";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			if(mappingId > 0) {
				pstmt.setInt(2, mappingId);
			} else {
				pstmt.setNull(2, java.sql.Types.INTEGER);
			}
			pstmt.setString(3, source);
			pstmt.setString(4, user);
			pstmt.setString(5, fileName);
			pstmt.setString(6, filePath);
			ResultSet rs = pstmt.executeQuery();
			rs.next();
			return rs.getInt(1);
		}
	}

	/*
	 * Most recent first.  user is null for every file of the organisation, otherwise only the files that person sent
	 */
	public ArrayList<ReportUpload> getUploads(Connection sd, int oId, String user, int limit) throws SQLException {
		if(limit <= 0 || limit > MAX_LIST) {
			limit = MAX_LIST;
		}
		String sql = SELECT + "where u.o_id = ? "
				+ (user != null ? "and u.user_name = ? " : "")
				+ "order by u.id desc limit ?";
		ArrayList<ReportUpload> uploads = new ArrayList<> ();
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			int idx = 1;
			pstmt.setInt(idx++, oId);
			if(user != null) {
				pstmt.setString(idx++, user);
			}
			pstmt.setInt(idx++, limit);
			ResultSet rs = pstmt.executeQuery();
			while(rs.next()) {
				uploads.add(get(rs, false));
			}
		}
		return uploads;
	}

	/*
	 * A file with its errors, or null if it is not in the organisation or, when user is given, was not sent by them
	 */
	public ReportUpload getUpload(Connection sd, int oId, String user, int id) throws SQLException {
		String sql = SELECT + "where u.o_id = ? and u.id = ? "
				+ (user != null ? "and u.user_name = ? " : "");
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, oId);
			pstmt.setInt(2, id);
			if(user != null) {
				pstmt.setString(3, user);
			}
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				return get(rs, true);
			}
		}
		return null;
	}

	private ReportUpload get(ResultSet rs, boolean withErrors) throws SQLException {
		ReportUpload u = new ReportUpload();
		u.id = rs.getInt("id");
		u.mappingId = rs.getInt("mapping_id");
		u.mappingName = rs.getString("mapping_name");
		u.mappingVersion = rs.getInt("mapping_version");
		u.source = rs.getString("source");
		u.user = rs.getString("user_name");
		u.fileName = rs.getString("file_name");
		u.fileType = ReportFileReader.getFileType(u.fileName);
		u.filePath = rs.getString("file_path");
		u.fileKept = u.filePath != null;
		u.uploadTime = rs.getString("upload_time");
		u.processedTime = rs.getString("processed_time");
		u.status = rs.getString("status");
		u.created = rs.getInt("created");
		u.updated = rs.getInt("updated");
		u.errorCount = rs.getInt("error_count");
		if(withErrors) {
			String errors = rs.getString("errors");
			if(errors != null) {
				Type type = new TypeToken<ArrayList<IngestResult.IngestError>>() {}.getType();
				u.errors = new Gson().fromJson(errors, type);
			}
		}
		return u;
	}
}
