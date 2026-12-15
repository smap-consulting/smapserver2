/*****************************************************************************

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

 ******************************************************************************/

import java.io.ByteArrayInputStream;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.ResourceBundle;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.xml.parsers.DocumentBuilderFactory;

import org.apache.commons.io.FileUtils;
import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.ingest.IngestResult;
import org.smap.sdal.ingest.InstanceXmlBuilder;
import org.smap.sdal.ingest.RecordBuilder;
import org.smap.sdal.ingest.ReportFile;
import org.smap.sdal.ingest.ReportFileReader;
import org.smap.sdal.ingest.ReportMapping;
import org.smap.sdal.ingest.ReportMappingManager;
import org.smap.sdal.ingest.TargetSurvey;
import org.smap.sdal.ingest.TemplateMatcher;
import org.smap.sdal.legacy.SurveyInstance;
import org.smap.sdal.legacy.SurveyTemplate;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.SubmissionEventManager;
import org.smap.sdal.managers.SurveyManager;
import org.smap.sdal.managers.UploadEventManager;
import org.smap.sdal.model.DatabaseConnections;
import org.smap.sdal.model.Organisation;
import org.smap.sdal.model.Survey;
import org.smap.sdal.model.UploadEvent;
import org.smap.subscribers.SubRelationalDB;
import org.smap.subscribers.Subscriber;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

/*
 * Ingest module: apply report files.  A file is read with its mapping, every record checked (the same dry run
 * an administrator sees when testing a mapping), and then the records of every survey are applied as one
 * transaction, so a file is applied in full or not at all.  Each record then gets its upload event and its
 * submission event, so notifications, tasks and cases follow as they do for any submission
 */
public class ReportIngestProcessor {

	public static final String AGENT = "ingest";		// Device and agent of the records, and the queue name of their upload events

	private static Logger log = Logger.getLogger(Subscriber.class.getName());
	private static final Gson gson = new GsonBuilder().disableHtmlEscaping().create();

	private String confFilePath;
	private final LogManager lm = new LogManager();

	/*
	 * A report file waiting to be applied
	 */
	static class Upload {
		int id;
		int oId;
		int mappingId;
		String user;
		String fileName;
		String filePath;
	}

	private class Loop implements Runnable {
		DatabaseConnections dbc = new DatabaseConnections();
		DocumentBuilderFactory dbf = GeneralUtilityMethods.getDocumentBuilderFactory();
		String basePath;
		String hostname;

		Loop(String basePath, String hostname) {
			this.basePath = basePath;
			this.hostname = hostname;
		}

		public void run() {
			int delaySecs = 2;
			boolean requeued = false;
			boolean loop = true;
			while(loop) {
				String control = GeneralUtilityMethods.getSettingFromFile(basePath + "/settings/subscriber");
				if(control != null && control.equals("stop")) {
					log.info("---------- Report Ingest Processor Stopped");
					loop = false;
				} else {
					boolean found = false;
					try {
						GeneralUtilityMethods.getDatabaseConnections(dbf, dbc, confFilePath);
						if(!requeued) {
							requeue(dbc.sd, hostname);
							requeued = true;
						}
						Upload u = dequeue(dbc.sd, hostname);
						if(u != null) {
							found = true;
							process(dbc, u, basePath, hostname);
						}
					} catch (Throwable e) {
						if(GeneralUtilityMethods.isTransientConnectionError(e)) {
							log.log(Level.WARNING, "Database unavailable, will retry: " + e.getMessage());
						} else {
							log.log(Level.SEVERE, e.getMessage(), e);
						}
					}
					if(!found) {
						try {
							Thread.sleep(delaySecs * 1000);
						} catch (Exception e) {
						}
					}
				}
			}
			try {if (dbc.sd != null) { dbc.sd.close();}} catch (SQLException e) {}
			try {if (dbc.results != null) { dbc.results.close();}} catch (SQLException e) {}
		}
	}

	public void go(String smapId, String basePath, String hostname) {
		confFilePath = "./" + smapId;
		Thread t = new Thread(new Loop(basePath, hostname));
		t.start();
	}

	/*
	 * Files this host was working on when it stopped are applied again.  This is safe because the business keys
	 * make records applied before the stop into updates with the same values
	 */
	static void requeue(Connection sd, String hostname) throws SQLException {
		String sql = "update report_upload set status = 'queued' "
				+ "where status in ('processing', 'applying') "
				+ "and worker_host = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, hostname);
			int count = pstmt.executeUpdate();
			if(count > 0) {
				log.info("Report ingest: queued again " + count + " files that were being applied when this host stopped");
			}
		}
	}

	static Upload dequeue(Connection sd, String hostname) throws SQLException {
		String sql = "update report_upload set status = 'processing', worker_host = ? "
				+ "where id = (select id from report_upload where status = 'queued' "
				+ "order by id for update skip locked limit 1) "
				+ "returning id, o_id, mapping_id, user_name, file_name, file_path";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, hostname);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				Upload u = new Upload();
				u.id = rs.getInt(1);
				u.oId = rs.getInt(2);
				u.mappingId = rs.getInt(3);
				u.user = rs.getString(4);
				u.fileName = rs.getString(5);
				u.filePath = rs.getString(6);
				return u;
			}
		}
		return null;
	}

	/*
	 * Apply one file.  Any problem fails the whole file, with the reasons saved for the person who sent it
	 */
	void process(DatabaseConnections dbc, Upload u, String basePath, String hostname) throws SQLException {

		Connection sd = dbc.sd;
		Connection cResults = dbc.results;
		ResourceBundle l = getLocalisation(sd, u.oId);
		ArrayList<File> written = new ArrayList<> ();
		ReportMapping m = null;

		log.info("Report ingest: file " + u.id + " " + u.fileName);
		try {
			/*
			 * Is the person who sent it still allowed to
			 */
			if(!GeneralUtilityMethods.hasSecurityGroup(sd, u.user, Authorise.ADMIN_ID)
					&& !GeneralUtilityMethods.hasSecurityGroup(sd, u.user, Authorise.TEMPLATE_SUBMIT_ID)) {
				throw new ApplicationException(l.getString("ing_not_allowed"));
			}

			/*
			 * Read the file and find its mapping
			 */
			String fileType = ReportFileReader.getFileType(u.fileName);
			if(fileType == null) {
				throw new ApplicationException(l.getString("ing_type"));
			}
			ReportFile file = new ReportFileReader(l).read(new File(u.filePath), fileType);

			ReportMappingManager mm = new ReportMappingManager(l);
			TemplateMatcher tm = new TemplateMatcher(l);
			if(u.mappingId > 0) {
				m = mm.getMapping(sd, u.oId, u.mappingId);
				if(m == null || !m.active) {
					throw new ApplicationException(l.getString("ing_no_mapping"));
				}
				String failed = tm.failedRule(file, m);
				if(failed != null) {
					throw new ApplicationException(failed);
				}
			} else {
				m = tm.identify(file, mm.getMappings(sd, u.oId));
			}
			saveMapping(sd, u.id, m);

			ArrayList<String> problems = mm.validate(sd, u.oId, m);
			if(!problems.isEmpty()) {
				throw new ApplicationException(String.join("; ", problems));
			}
			ArrayList<String> noAccess = mm.inaccessibleSurveys(sd, u.oId, u.user,
					GeneralUtilityMethods.isSuperUser(sd, u.user), m);
			if(!noAccess.isEmpty()) {
				throw new ApplicationException(l.getString("ing_no_access").replace("%s1", String.join(", ", noAccess)));
			}

			/*
			 * Check every record
			 */
			IngestResult result = new RecordBuilder(l).build(sd, cResults, u.oId, file, m);
			if(result.hasErrors()) {
				finish(sd, u.id, "failed", result.errors, 0, 0);
				lm.writeLogOrganisation(sd, u.oId, u.user, LogManager.INGEST,
						l.getString("ing_log_failed").replace("%s1", u.fileName).replace("%s2", String.valueOf(result.errors.size())), 0);
				return;
			}

			/*
			 * The submissions, written where uploads are written
			 */
			SurveyManager sm = new SurveyManager(l, "UTC");
			HashMap<String, Survey> surveys = new HashMap<> ();
			HashMap<String, SurveyTemplate> templates = new HashMap<> ();
			HashMap<String, TargetSurvey> targets = new HashMap<> ();
			ArrayList<SubRelationalDB.BatchItem> items = new ArrayList<> ();
			ArrayList<String> instancePaths = new ArrayList<> ();
			for(IngestResult.Record r : result.records) {
				Survey survey = surveys.get(r.survey);
				if(survey == null) {
					survey = sm.getSurveyId(sd, r.survey);
					SurveyTemplate template = new SurveyTemplate(l);
					template.readDatabase(sd, cResults, r.survey, false);
					surveys.put(r.survey, survey);
					templates.put(r.survey, template);
					targets.put(r.survey, TargetSurvey.get(sd, u.oId, r.survey));
				}
				SurveyTemplate template = templates.get(r.survey);
				TargetSurvey ts = targets.get(r.survey);

				String instanceId = "uuid:" + UUID.randomUUID();
				String xml = InstanceXmlBuilder.build(r.survey, ts.version, instanceId, r.values, template.getQuestionPaths());
				String dir = String.valueOf(UUID.randomUUID());
				File instanceDir = new File(basePath + "/uploadedSurveys/" + r.survey + "/" + dir);
				FileUtils.forceMkdir(instanceDir);
				File f = new File(instanceDir, dir + ".xml");
				FileUtils.writeStringToFile(f, xml, StandardCharsets.UTF_8);
				written.add(instanceDir);
				instancePaths.add(f.getAbsolutePath());

				SurveyInstance instance = new SurveyInstance(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
				template.extendInstance(sd, instance, true, survey);

				SubRelationalDB.BatchItem item = new SubRelationalDB.BatchItem();
				item.instance = instance;
				item.survey = survey;
				item.updateId = r.existingInstanceId;
				item.presentCols = new HashSet<> ();
				for(String q : r.values.keySet()) {
					item.presentCols.add(ts.questions.get(q).column);
				}
				items.add(item);
			}

			/*
			 * Apply them all, or none
			 */
			setStatus(sd, u.id, "applying");
			String server = GeneralUtilityMethods.getSubmissionServer(sd);
			Date uploadTime = new Date();
			new SubRelationalDB().applyBatch(log, items, u.user, server, AGENT, confFilePath, basePath, uploadTime, l);
			written.clear();		// Applied, so the submissions are kept

			/*
			 * The upload events, and the submission events that send notifications and the rest
			 */
			SubmissionEventManager sem = new SubmissionEventManager();
			int eId = GeneralUtilityMethods.getEnterpriseId(sd, u.user);
			for(int i = 0; i < items.size(); i++) {
				SubRelationalDB.BatchItem item = items.get(i);
				String path = instancePaths.get(i);
				UploadEvent ue = new UploadEvent();
				ue.setUserName(u.user);
				ue.setServerName(server);
				ue.setSurveyId(item.survey.getId());
				ue.setIdent(item.survey.getIdent());
				ue.setFilePath(path);
				ue.setFileName(new File(path).getName());
				ue.setOrigSurveyIdent(new File(path).getName());
				ue.setProjectId(item.survey.getPId());
				ue.setOrganisationId(u.oId);
				ue.setEnterpriseId(eId);
				ue.setUploadTime(uploadTime);
				ue.setSurveyName(item.survey.getDisplayName());
				ue.setInstanceId(item.instance.getUuid());
				ue.setUpdateId(item.updateId);
				ue.setStatus("success");
				ue.setIncomplete(false);
				ue.setFormStatus("complete");
				ue.setTemporaryUser(false);
				ue.setImei(AGENT);
				ue.setAgent(AGENT);
				ue.setReportUploadId(u.id);
				int ueId = UploadEventManager.writeApplied(sd, ue, AGENT, hostname);
				sem.writeToQueue(log, sd, ueId, null, item.thread);
				try {
					GeneralUtilityMethods.sendToS3(sd, path, u.oId, false);
				} catch (Exception e) {
					log.log(Level.SEVERE, e.getMessage(), e);
				}
			}

			finish(sd, u.id, "success", null, result.creates, result.updates);
			lm.writeLogOrganisation(sd, u.oId, u.user, LogManager.INGEST,
					l.getString("ing_log_applied").replace("%s1", u.fileName)
						.replace("%s2", String.valueOf(result.creates)).replace("%s3", String.valueOf(result.updates)), 0);
			log.info("Report ingest: file " + u.id + " applied, " + result.creates + " created, " + result.updates + " updated");

		} catch (Throwable e) {		// Errors as well, so the file is failed and this processor keeps running
			String msg = e.getMessage();
			if(!(e instanceof ApplicationException)) {
				log.log(Level.SEVERE, "Report ingest: file " + u.id, e);
				msg = l.getString("ing_apply_failed");		// The details, which can include sql, are in the log
			}
			ArrayList<IngestResult.IngestError> errors = new ArrayList<> ();
			IngestResult r = new IngestResult();
			r.addError(null, 0, null, msg);
			errors.addAll(r.errors);
			finish(sd, u.id, "failed", errors, 0, 0);
			lm.writeLogOrganisation(sd, u.oId, u.user, LogManager.INGEST,
					l.getString("ing_log_failed").replace("%s1", u.fileName).replace("%s2", "1"), 0);
		} finally {
			for(File dir : written) {
				try {FileUtils.deleteDirectory(dir);} catch (Exception e) {}
			}
		}
	}

	private static void saveMapping(Connection sd, int id, ReportMapping m) throws SQLException {
		String sql = "update report_upload set mapping_id = ?, mapping_version = ?, mapping_snapshot = ? where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setInt(1, m.id);
			pstmt.setInt(2, m.version);
			pstmt.setString(3, gson.toJson(m));
			pstmt.setInt(4, id);
			pstmt.executeUpdate();
		}
	}

	private static void setStatus(Connection sd, int id, String status) throws SQLException {
		try (PreparedStatement pstmt = sd.prepareStatement("update report_upload set status = ? where id = ?")) {
			pstmt.setString(1, status);
			pstmt.setInt(2, id);
			pstmt.executeUpdate();
		}
	}

	private static void finish(Connection sd, int id, String status, List<IngestResult.IngestError> errors,
			int created, int updated) throws SQLException {
		String sql = "update report_upload set status = ?, errors = ?, created = ?, updated = ?, processed_time = now() "
				+ "where id = ?";
		try (PreparedStatement pstmt = sd.prepareStatement(sql)) {
			pstmt.setString(1, status);
			pstmt.setString(2, errors == null ? null : gson.toJson(errors));
			pstmt.setInt(3, created);
			pstmt.setInt(4, updated);
			pstmt.setInt(5, id);
			pstmt.executeUpdate();
		}
	}

	/*
	 * Messages in the organisation's language, as for submissions
	 */
	private static ResourceBundle getLocalisation(Connection sd, int oId) {
		Locale locale = new Locale("en");
		try {
			Organisation o = GeneralUtilityMethods.getOrganisation(sd, oId);
			if(o != null && o.locale != null) {
				locale = new Locale(o.locale);
			}
		} catch (Exception e) {
		}
		return ResourceBundle.getBundle("org.smap.sdal.resources.SmapResources", locale);
	}
}
