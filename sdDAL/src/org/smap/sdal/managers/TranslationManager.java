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

package org.smap.sdal.managers;

import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

import jakarta.servlet.http.HttpServletRequest;

import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.UtilityMethodsEmail;
import org.smap.sdal.Utilities.OrgCachedResource;
import org.smap.sdal.model.ManifestValue;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;


public class TranslationManager {
	
	private static Logger log =
			 Logger.getLogger(TranslationManager.class.getName());

	private String manifestQuerySql = 
			" from translation t, survey s "
					+ "where s.s_id = t.s_id "
					+ "and (t.type = 'image' or t.type = 'video' or t.type = 'audio') "
					+ "and t.s_id = ?";
	
	private String defaultImageSql = 
			"from question q, form f "
					+ "where q.f_id = f.f_id "
					+ "and f.s_id = ? "
					+ "and q.qtype = 'image' "
					+ "and q.defaultanswer is not null "
					+ "and q.defaultanswer != ''";
	
	public List<ManifestValue> getManifestBySurvey(Connection sd, 
			String user, 
			int surveyId,
			String basePath,
			String surveyIdent,
			boolean forDevice
			)	throws SQLException {
		
		HashMap<String, String> files = new HashMap<String, String> ();
		ArrayList<ManifestValue> manifests = new ArrayList<ManifestValue>();	// Results of request
		int oId = GeneralUtilityMethods.getOrganisationId(sd, user);
		
		String sqlQuestionLevel = "select t.text_id, t.type, t.value " +
				manifestQuerySql;
		PreparedStatement pstmtQuestionLevel = null;
		
		String sqlDefaultImage = "select q.defaultanswer " +
				defaultImageSql;
		PreparedStatement pstmtDefaultImage = null;
		
		try {
			
			/*
			 * Get Question and Option level manifests from the translation table
			 * These are items such as images, audio, video
			 */
			pstmtQuestionLevel = sd.prepareStatement(sqlQuestionLevel);	 			
			pstmtQuestionLevel.setInt(1, surveyId);
			//log.fine("xxxx: get question and option level manifests: " + pstmtQuestionLevel.toString());
			ResultSet rs = pstmtQuestionLevel.executeQuery();
			
			while (rs.next()) {								
	
				ManifestValue m = new ManifestValue();
				m.sId = surveyId;
				m.text_id = rs.getString(1);
				m.type = rs.getString(2);
				m.value = rs.getString(3);
								
				if(m.value != null) {
					// Get file name from value (Just for legacy, new media should be stored as the file name only)
					int idx = m.value.lastIndexOf('/');	
					m.fileName = m.value.substring(idx + 1);					
					UtilityMethodsEmail.getFileUrl(m, surveyIdent, m.fileName, basePath, oId, surveyId, forDevice);		// Url will be null if file does not exist
					
					// Make sure we have not already added this file (Happens with multiple languages referencing the same file)
					if(files.get(m.fileName) == null) {
						files.put(m.fileName, m.fileName);
						manifests.add(m);
					}
				}
			} 
			
			List<ManifestValue> surveyManifests = getSurveyManifests(sd, surveyId, surveyIdent, basePath, 
					oId, false, forDevice);
			manifests.addAll(surveyManifests);
			
			/*
			 * Get default image sql
			 */
			pstmtDefaultImage = sd.prepareStatement(sqlDefaultImage);	 			
			pstmtDefaultImage.setInt(1, surveyId);

			//log.fine("xxxx: get default image manifests: " + pstmtQuestionLevel.toString());
			rs = pstmtDefaultImage.executeQuery();
				
			while (rs.next()) {		
				
				ManifestValue m = new ManifestValue();
				m.sId = surveyId;
				m.type = "image";
				m.value = rs.getString(1);
				
				if(m.value != null) {
					// Get file name from value (Just for legacy, new media should be stored as the file name only)
					int idx = m.value.lastIndexOf('/');	
					m.fileName = m.value.substring(idx + 1);					
					UtilityMethodsEmail.getFileUrl(m, surveyIdent, m.fileName, basePath, oId, surveyId, forDevice);		// Url will be null if file does not exist
					
					// Make sure we have not already added this file (Happens with multiple languages referencing the same file)
					if(files.get(m.fileName) == null) {
						files.put(m.fileName, m.fileName);
						manifests.add(m);
					}
				}
			}
			
		} catch (SQLException e) {
			log.log(Level.SEVERE,"Error", e);
			throw e;
		} finally {
			if (pstmtQuestionLevel != null) { try {pstmtQuestionLevel.close();} catch (SQLException e) {}}
			if (pstmtDefaultImage != null) { try {pstmtDefaultImage.close();} catch (SQLException e) {}}
		}
		
		return manifests;
	}
	
	
	/*
	 * Get the manifest items to linked forms and csv files
	 * Survey level manifests are used to look up reference data
	 */
	public List<ManifestValue> getSurveyManifests(Connection sd,  
			int surveyId,
			String surveyIdent,
			String basePath,
			int oId,
			boolean linkedOnly,
			boolean forDevice
			)	throws SQLException {
		
		ArrayList<ManifestValue> manifests = new ArrayList<ManifestValue>();	// Results of request
		
		String sql = "select manifest from survey where s_id = ? and manifest is not null; ";
		PreparedStatement pstmt = null;
		
		try {
			
			ResultSet rs = null;
			
			/*
			 * Get Survey Level manifests from survey table
			 */
			pstmt = sd.prepareStatement(sql);	 			
			pstmt.setInt(1, surveyId);
			
			//log.fine("xxxx get survey manifests: " + pstmt.toString());
			rs = pstmt.executeQuery();
			if(rs.next()) {
				String manifestString = rs.getString(1);
				Type type = new TypeToken<ArrayList<String>>(){}.getType();
				ArrayList<String> manifestList = new Gson().fromJson(manifestString, type);
				
				for(int i = 0; i < manifestList.size(); i++) {
					
					ManifestValue m = new ManifestValue();
					m.fileName = manifestList.get(i);
					m.sId = surveyId;					
					
					if(m.fileName.equals("linked_self")) {
						m.fileName = "linked_" + surveyIdent;
					} else if(m.fileName.equals("linked_s_pd_self")) {
						m.fileName = "linked_s_pd_" + surveyIdent;
					} else if(m.fileName.startsWith("chart_self")) {
						m.fileName = m.fileName.replace("chart_self", "chart_" + surveyIdent);
					}
					
					if(OrgCachedResource.isCached(sd, oId, m.fileName)) {
						// The survey manifest may hold the name with or without its .csv
						// suffix. Everything downstream - the url, the cached file path and
						// the name published to the device - appends .csv itself, so strip
						// it here or the file arrives as name.csv.csv and the form, which
						// asks for name.csv, cannot find it.
						m.fileName = OrgCachedResource.baseName(m.fileName);
						m.type = OrgCachedResource.getType(sd, oId, m.fileName);
						String urlBase = forDevice ? "/resource/" : "/surveyKPI/file/";
						m.url = urlBase + m.fileName + ".csv/organisation";
						manifests.add(m);
					} else if(m.fileName.endsWith(".csv") || m.fileName.endsWith(".zip")) {
						if(!linkedOnly) {
							m.type = "csv";
							UtilityMethodsEmail.getFileUrl(m, surveyIdent, m.fileName, basePath, oId, surveyId, forDevice);
							manifests.add(m);
						}
					} else {
						String urlBase = forDevice ? "/resource/" : "/surveyKPI/file/";
						m.type = "linked";
						m.linkedSurveyIdent = m.fileName.substring("linked_".length());
						m.url = urlBase + m.fileName + ".csv/survey/" + surveyId + "?linked=true";
						manifests.add(m);
					}				
				}
			}
					
		} catch (SQLException e) {
			log.log(Level.SEVERE,"Error", e);
			throw e;
		} finally {
			if (pstmt != null) { try {pstmt.close();} catch (SQLException e) {}}
		}
		
		return manifests;
	}
	
	/*
	 * Get pulldata manifest entries for webforms. Three source types are supported:
	 *   csv       - a CSV file uploaded to the server
	 *   sharepoint - a SharePoint list synchronised into a csvtable
	 *   linked    - data from another survey
	 */
	public List<ManifestValue> getPulldataManifests(Connection sd,
			int surveyId,
			HttpServletRequest request) throws SQLException {

		ArrayList<ManifestValue> manifests = new ArrayList<>();

		String sqlManifest = "select manifest from survey where s_id = ? and manifest is not null";
		String sqlUsed = "select count(*) from question q, form f "
				+ "where q.f_id = f.f_id "
				+ "and f.s_id = ? "
				+ "and q.calculate like ?";

		PreparedStatement pstmtManifest = null;
		PreparedStatement pstmtUsed = null;

		try {
			pstmtManifest = sd.prepareStatement(sqlManifest);
			pstmtManifest.setInt(1, surveyId);
			log.fine("getPulldataManifests: " + pstmtManifest);

			pstmtUsed = sd.prepareStatement(sqlUsed);
			pstmtUsed.setInt(1, surveyId);

			ResultSet rsManifest = pstmtManifest.executeQuery();
			if(!rsManifest.next()) {
				return manifests;
			}

			Type listType = new TypeToken<ArrayList<String>>(){}.getType();
			ArrayList<String> manifestList = new Gson().fromJson(rsManifest.getString(1), listType);
			String surveyIdent = GeneralUtilityMethods.getSurveyIdent(sd, surveyId);
			int oId = GeneralUtilityMethods.getOrganisationIdForSurvey(sd, surveyId);

			for(String fileName : manifestList) {
				ManifestValue m = new ManifestValue();
				m.fileName = fileName;
				m.sId = surveyId;

				if(OrgCachedResource.isCached(sd, oId, fileName)) {
					m.type = OrgCachedResource.getType(sd, oId, fileName);
					// strip .csv suffix if present so baseName matches the pulldata() argument
					m.baseName = OrgCachedResource.baseName(fileName);
				} else if(fileName.endsWith(".csv")) {
					m.type = "csv";
					m.baseName = fileName.substring(0, fileName.length() - 4);
				} else {
					m.type = "linked";
					m.baseName = fileName;
				}

				// Check that this manifest entry is actually referenced by a pulldata() calculation
				pstmtUsed.setString(2, "%pulldata%" + m.baseName + "%");
				log.fine("getPulldataManifests checking used: " + pstmtUsed);
				ResultSet rsUsed = pstmtUsed.executeQuery();
				boolean used = rsUsed.next() && rsUsed.getInt(1) > 0;
				rsUsed.close();

				if(!used) continue;

				if(m.type.equals("csv")) {
					UtilityMethodsEmail.getFileUrl(m, surveyIdent, m.fileName, GeneralUtilityMethods.getBasePath(request), oId, surveyId, false);
				} else if(m.type.equals("linked")) {
					if(m.fileName.equals("linked_self")) {
						m.fileName = "linked_" + surveyIdent;
					} else if(m.fileName.equals("linked_s_pd_self")) {
						m.fileName = "linked_s_pd_" + surveyIdent;
					}
				}
				// sharepoint: no extra fields needed — caller uses baseName to open csvtable

				manifests.add(m);
			}

		} catch (SQLException e) {
			log.log(Level.SEVERE, "Error", e);
			throw e;
		} finally {
			if(pstmtManifest != null) { try { pstmtManifest.close(); } catch(SQLException e) {}}
			if(pstmtUsed != null) { try { pstmtUsed.close(); } catch(SQLException e) {}}
		}

		return manifests;
	}
	
	/*
	 * Returns true if the survey has a manifest at either the survey or question level
	 */
	public boolean hasManifest(Connection sd, 
			String user, 
			int surveyId
			)	throws SQLException {
		
		boolean hasManifest = false;
		
		// Test for a question level manifest
		String sqlQuestionLevel = "select count(*) " +
				manifestQuerySql;
		
		// Test for a survey level manifest
		String sqlSurveyLevel = "select manifest from survey where s_id = ? and manifest is not null";
		
		// Test for default images
		String sqlDefaultImages = "select count(*) " +
				defaultImageSql;
		
		PreparedStatement pstmtQuestionLevel = null;
		PreparedStatement pstmtSurveyLevel = null;
		PreparedStatement pstmtDefaultImages = null;
		
		try {
			ResultSet resultSet = null;
			pstmtQuestionLevel = sd.prepareStatement(sqlQuestionLevel);	 			
			pstmtQuestionLevel.setInt(1, surveyId);
			
			resultSet = pstmtQuestionLevel.executeQuery();
			
			if(resultSet.next()) {
				if(resultSet.getInt(1) > 0) {
					hasManifest = true;
				}
			}
			
			if(!hasManifest) {
				/*
				 * Test for a survey level manifest
				 */
				pstmtSurveyLevel = sd.prepareStatement(sqlSurveyLevel);
				pstmtSurveyLevel.setInt(1, surveyId);
				resultSet = pstmtSurveyLevel.executeQuery();
				
				if(resultSet.next()) {
					String manifest = resultSet.getString(1);	
					if(manifest.trim().length() > 0) {
						hasManifest = true;			
					}
				}
			}
			
			if(!hasManifest) {
				/*
				 * Test for default images
				 */
				pstmtDefaultImages = sd.prepareStatement(sqlDefaultImages);
				pstmtDefaultImages.setInt(1, surveyId);
				
				resultSet = pstmtDefaultImages.executeQuery();
				if(resultSet.next()) {
					if(resultSet.getInt(1) > 0) {
						hasManifest = true;
					}
				}
			}
			
		} catch (SQLException e) {
			log.log(Level.SEVERE,"Error", e);
			throw e;
		} finally {
			if (pstmtQuestionLevel != null) { try {pstmtQuestionLevel.close();} catch (SQLException e) {}}
			if (pstmtSurveyLevel != null) { try {pstmtSurveyLevel.close();} catch (SQLException e) {}}
			if (pstmtDefaultImages != null) { try {pstmtDefaultImages.close();} catch (SQLException e) {}}
		}
		
		return hasManifest;	
	}
	
}
