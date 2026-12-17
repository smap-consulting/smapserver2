package org.smap.sdal.managers;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

import org.smap.notifications.interfaces.S3AttachmentUpload;
import org.smap.notifications.interfaces.S3AttachmentUpload.StoredObject;

/*
 * Removes the files of erased surveys and organisations from S3.
 *
 * Erasing removes the local files at once but leaves their copies in S3 for keep_purge_days, so an erase
 * can still be undone by restoring a database backup, and the files are there to go with it.  Each erase
 * records the S3 folders it leaves behind.  The daily purge removes them once that time has passed,
 * unless the survey is back.
 *
 * A weekly sweep finds folders of surveys and organisations this server does not have, such as those
 * erased before erases were recorded.  It assumes the bucket is used by this server alone.
 */
public class StoragePurgeManager {

	private static Logger log = Logger.getLogger(StoragePurgeManager.class.getName());

	private static final long LOCK_KEY = 72619045L;
	private static final int PURGE_BATCH = 200;

	// Folders that hold a survey's files, each followed by the survey ident
	private static final String [] SURVEY_FOLDERS = {"attachments/", "uploadedSurveys/", "media/", "templates/survey/"};
	private static final String ORG_FOLDER = "media/organisation/";

	// Only folders named like a survey ident or an organisation id are ever removed
	private static final Pattern SURVEY_IDENT = Pattern.compile("s[0-9]+(_[0-9]+)+");
	private static final Pattern ORG_ID = Pattern.compile("[0-9]+");

	/*
	 * Record the S3 folders of an erased survey, to be removed later
	 */
	public void recordSurvey(Connection sd, int oId, String surveyIdent) throws SQLException {
		if(surveyIdent == null || !SURVEY_IDENT.matcher(surveyIdent).matches()) {
			return;
		}
		for(String folder : SURVEY_FOLDERS) {
			record(sd, oId, surveyIdent, folder + surveyIdent + "/");
		}
	}

	/*
	 * Record the S3 folder of a deleted organisation, to be removed later
	 */
	public void recordOrganisation(Connection sd, int oId) throws SQLException {
		record(sd, oId, null, ORG_FOLDER + oId + "/");
	}

	private void record(Connection sd, int oId, String surveyIdent, String prefix) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("insert into storage_purge (o_id, survey_ident, prefix, erased_at, status) "
				+ "values (?, ?, ?, now(), 'pending')")) {
			pstmt.setInt(1, oId);
			pstmt.setString(2, surveyIdent);
			pstmt.setString(3, prefix);
			pstmt.executeUpdate();
		}
	}

	/*
	 * Remove the folders of surveys and organisations erased more than keepDays ago, 0 keeps them for ever
	 * Returns the number of objects removed
	 */
	public int purge(Connection sd, String basePath, int keepDays) throws SQLException {

		if(keepDays <= 0 || !lock(sd)) {
			return 0;
		}
		int removed = 0;
		boolean autoCommit = sd.getAutoCommit();
		try {
			sd.setAutoCommit(true);		// Each folder is recorded as it is removed
			boolean s3 = S3AttachmentUpload.isEnabled(basePath);
			while(true) {
				List<Object []> rows = new ArrayList<>();
				try (PreparedStatement pstmt = sd.prepareStatement("select id, o_id, survey_ident, prefix from storage_purge "
						+ "where status = 'pending' "
						+ "and erased_at < now() - make_interval(days => ?) "
						+ "order by id limit " + PURGE_BATCH)) {
					pstmt.setInt(1, keepDays);
					ResultSet rs = pstmt.executeQuery();
					while(rs.next()) {
						rows.add(new Object [] {rs.getInt(1), rs.getInt(2), rs.getString(3), rs.getString(4)});
					}
				}
				for(Object [] r : rows) {
					int id = (Integer) r[0];
					int oId = (Integer) r[1];
					String surveyIdent = (String) r[2];
					String prefix = (String) r[3];

					String status;
					int objects = 0;
					if(surveyIdent != null ? surveyExists(sd, surveyIdent) : organisationExists(sd, oId)) {
						status = "kept";			// Back, such as from a database backup
					} else if(!isErasedFolder(prefix)) {
						status = "kept";			// Not a folder this removes
						log.info("Storage purge: not removed, unexpected folder " + prefix);
					} else {
						try {
							objects = s3 ? S3AttachmentUpload.deleteFolder(basePath, prefix) : 0;
							status = "purged";
						} catch (Exception e) {
							log.log(Level.SEVERE, "Storage purge: " + prefix, e);
							continue;				// Left pending, tried again tomorrow
						}
					}
					try (PreparedStatement pstmt = sd.prepareStatement("update storage_purge "
							+ "set status = ?, purged_at = now(), objects = ? where id = ?")) {
						pstmt.setString(1, status);
						pstmt.setInt(2, objects);
						pstmt.setInt(3, id);
						pstmt.executeUpdate();
					}
					removed += objects;
				}
				if(rows.size() < PURGE_BATCH) {
					break;
				}
			}
		} finally {
			try { sd.setAutoCommit(autoCommit); } catch (SQLException e) {}
			unlock(sd);
		}
		if(removed > 0) {
			log.info("Storage purge: " + removed + " objects of erased data removed from S3");
		}
		return removed;
	}

	/*
	 * Once a week, remove the files of surveys and organisations that are not on this server and that
	 * have not changed for keepDays.  It first runs keepDays after the upgrade that added it, so data
	 * erased before erases were recorded gets the same time to be restored.
	 * Returns the number of objects removed
	 */
	public int sweep(Connection sd, String basePath, int keepDays) throws SQLException {

		if(keepDays <= 0 || !S3AttachmentUpload.isEnabled(basePath) || !lock(sd)) {
			return 0;
		}
		int [] removed = {0};
		boolean autoCommit = sd.getAutoCommit();
		try {
			sd.setAutoCommit(true);
			// Claim the sweep, also stops a second server running it at the same time
			try (PreparedStatement pstmt = sd.prepareStatement("update server set storage_sweep_time = now() "
					+ "where coalesce(storage_sweep_start, now()) < now() - make_interval(days => ?) "
					+ "and (storage_sweep_time is null or storage_sweep_time < now() - interval '7 days')")) {
				pstmt.setInt(1, keepDays);
				if(pstmt.executeUpdate() == 0) {
					return 0;
				}
			}

			Instant cutoff = Instant.now().minus(keepDays, ChronoUnit.DAYS);

			// Erased recently, these wait for the purge
			Set<String> waiting = new HashSet<>();
			try (PreparedStatement pstmt = sd.prepareStatement("select prefix from storage_purge where status = 'pending'")) {
				ResultSet rs = pstmt.executeQuery();
				while(rs.next()) {
					waiting.add(rs.getString(1));
				}
			}

			HashMap<String, Boolean> surveys = new HashMap<>();
			HashMap<String, Boolean> orgs = new HashMap<>();
			for(String folder : SURVEY_FOLDERS) {
				S3AttachmentUpload.list(basePath, folder, page -> {
					List<String> keys = new ArrayList<>();
					for(StoredObject o : page) {
						try {
							if(o.lastModified == null || o.lastModified.isAfter(cutoff)) {
								continue;
							}
							String owner = ownerFolder(folder, o.key);
							if(owner == null || waiting.contains(owner)) {
								continue;
							}
							boolean exists;
							if(owner.startsWith(ORG_FOLDER)) {
								String id = owner.substring(ORG_FOLDER.length(), owner.length() - 1);
								Boolean e = orgs.get(id);
								if(e == null) {
									e = organisationExists(sd, Integer.parseInt(id));
									orgs.put(id, e);
								}
								exists = e;
							} else {
								String ident = owner.substring(folder.length(), owner.length() - 1);
								Boolean e = surveys.get(ident);
								if(e == null) {
									e = surveyExists(sd, ident);
									surveys.put(ident, e);
								}
								exists = e;
							}
							if(!exists) {
								keys.add(o.key);
							}
						} catch (Exception e) {
							log.log(Level.SEVERE, "Storage sweep: " + o.key, e);
						}
					}
					if(!keys.isEmpty()) {
						removed[0] += S3AttachmentUpload.deleteKeys(basePath, keys);
					}
				});
			}
		} finally {
			try { sd.setAutoCommit(autoCommit); } catch (SQLException e) {}
			unlock(sd);
		}
		log.info("Storage sweep: " + removed[0] + " objects of surveys and organisations no longer on the server removed from S3");
		return removed[0];
	}

	/*
	 * The survey or organisation folder an object is in, such as "attachments/s1_23/", or null if it
	 * is not in one this may remove
	 */
	private String ownerFolder(String folder, String key) {
		String rest = key.substring(folder.length());
		int idx = rest.indexOf('/');
		if(idx <= 0) {
			return null;
		}
		String name = rest.substring(0, idx);
		if(folder.equals("media/") && name.equals("organisation")) {
			String orgRest = rest.substring(idx + 1);
			int idx2 = orgRest.indexOf('/');
			if(idx2 <= 0 || !ORG_ID.matcher(orgRest.substring(0, idx2)).matches()) {
				return null;
			}
			return ORG_FOLDER + orgRest.substring(0, idx2) + "/";
		}
		if(!SURVEY_IDENT.matcher(name).matches()) {
			return null;
		}
		return folder + name + "/";
	}

	/*
	 * A folder recorded by an erase, checked again before anything is removed
	 */
	private boolean isErasedFolder(String prefix) {
		if(prefix == null) {
			return false;
		}
		if(prefix.startsWith(ORG_FOLDER)) {
			String id = prefix.substring(ORG_FOLDER.length());
			return id.endsWith("/") && ORG_ID.matcher(id.substring(0, id.length() - 1)).matches();
		}
		for(String folder : SURVEY_FOLDERS) {
			if(prefix.startsWith(folder)) {
				String ident = prefix.substring(folder.length());
				return ident.endsWith("/") && SURVEY_IDENT.matcher(ident.substring(0, ident.length() - 1)).matches();
			}
		}
		return false;
	}

	/*
	 * Any survey with the ident, including deleted ones that can still be restored
	 */
	private boolean surveyExists(Connection sd, String ident) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select 1 from survey where ident = ?")) {
			pstmt.setString(1, ident);
			return pstmt.executeQuery().next();
		}
	}

	private boolean organisationExists(Connection sd, int oId) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select 1 from organisation where id = ?")) {
			pstmt.setInt(1, oId);
			return pstmt.executeQuery().next();
		}
	}

	private boolean lock(Connection sd) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("select pg_try_advisory_lock(?)")) {
			pstmt.setLong(1, LOCK_KEY);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() && rs.getBoolean(1);
		}
	}

	private void unlock(Connection sd) {
		try (PreparedStatement pstmt = sd.prepareStatement("select pg_advisory_unlock(?)")) {
			pstmt.setLong(1, LOCK_KEY);
			pstmt.executeQuery();
		} catch (SQLException e) {
			log.log(Level.SEVERE, "Storage purge unlock", e);
		}
	}
}
