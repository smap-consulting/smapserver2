package org.smap.sdal.managers;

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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.logging.Logger;
import java.util.regex.Pattern;

import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.Utilities.Ulid;
import org.smap.sdal.model.Interface;
import org.smap.sdal.model.InterfaceFieldMap;
import org.smap.sdal.model.NotifyDetails;
import org.smap.sdal.model.SharePointColumnMap;
import org.smap.sdal.model.SharePointConnection;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import com.google.gson.reflect.TypeToken;

/*
 * Notifications that send records to an interface
 *
 * The notification holds the interface id and a field map: which question goes to which field of
 * the other system.  SharePoint writes a list item.  The WFP Gateway pushes a create event the
 * first time a case is sent and update events after that, carrying only the fields that changed.
 */
public class InterfaceNotifyManager {

	private static Logger log = Logger.getLogger(InterfaceNotifyManager.class.getName());

	public static final String TARGET = "interface";
	public static final String LEGACY_SHAREPOINT_TARGET = "sharepoint_list";

	private static final Pattern AGENCY = Pattern.compile("^[a-z0-9]{2,20}$");
	private static final Pattern WFP_FIELD = Pattern.compile("^(case_data|contact_data)(\\.[a-z0-9_]+){1,3}$");

	// -------------------------------------------------------------------------
	// Saving a notification
	// -------------------------------------------------------------------------

	/*
	 * Check the details before a notification is saved, and fill in the interface type
	 * notificationId is 0 for a new notification
	 */
	public void validate(Connection sd, int oId, int notificationId, NotifyDetails nd) throws Exception {
		if(nd == null || nd.interface_id <= 0) {
			throw new IllegalArgumentException("Select an interface");
		}
		Interface i = new InterfaceManager().get(sd, oId, nd.interface_id);
		if(i == null) {
			throw new IllegalArgumentException("Interface not found");
		}
		nd.if_type = i.type;

		if(nd.if_map == null) {
			nd.if_map = new ArrayList<>();
		}
		boolean receives = false;
		for(InterfaceFieldMap m : nd.if_map) {
			if(empty(m.question) || empty(m.external)) {
				throw new IllegalArgumentException("Each field needs a question and an external field");
			}
			m.question = m.question.trim();
			m.external = m.external.trim();
			if(empty(m.direction)) {
				m.direction = InterfaceFieldMap.OUT;
			}
			if(!InterfaceFieldMap.OUT.equals(m.direction) && !InterfaceFieldMap.IN.equals(m.direction)
					&& !InterfaceFieldMap.BOTH.equals(m.direction)) {
				throw new IllegalArgumentException("Unknown direction: " + m.direction);
			}
			if(m.type != null && !m.type.isEmpty() && !"number".equals(m.type) && !"boolean".equals(m.type)) {
				throw new IllegalArgumentException("Unknown field type: " + m.type);
			}
			receives = receives || m.receives();
		}

		if(Interface.TYPE_SHAREPOINT.equals(i.type)) {
			if(empty(nd.if_resource)) {
				throw new IllegalArgumentException("Select a SharePoint list");
			}
			if(empty(nd.if_operation)) {
				nd.if_operation = "insert";
			}
			if("update".equals(nd.if_operation) && (empty(nd.if_match_external) || empty(nd.if_match_question))) {
				throw new IllegalArgumentException("An update needs the column and question to match on");
			}
			for(InterfaceFieldMap m : nd.if_map) {
				m.direction = InterfaceFieldMap.OUT;		// SharePoint is only written to
			}
		} else if(Interface.TYPE_WFP.equals(i.type)) {
			nd.if_target_agency = nd.if_target_agency == null ? "" : nd.if_target_agency.trim().toLowerCase();
			if(!AGENCY.matcher(nd.if_target_agency).matches()) {
				throw new IllegalArgumentException("The target agency must be a short code of letters and digits");
			}
			boolean hasCaseNumber = false;
			for(InterfaceFieldMap m : nd.if_map) {
				if(!WFP_FIELD.matcher(m.external).matches()) {
					throw new IllegalArgumentException("Not a WFP field: " + m.external);
				}
				if("case_data.case_number".equals(m.external)) {
					hasCaseNumber = true;
				}
			}
			if(!hasCaseNumber) {
				throw new IllegalArgumentException("Map a question to case_data.case_number, it identifies the case");
			}
			if(receives && otherReceiver(sd, i.id, notificationId)) {
				throw new IllegalArgumentException(
						"Another notification already receives updates from this interface");
			}
		} else {
			throw new IllegalArgumentException("Records cannot be sent to this type of interface");
		}
	}

	/*
	 * Events from an interface are applied by one notification, so there is no doubt which form
	 * and map apply
	 */
	private boolean otherReceiver(Connection sd, int interfaceId, int notificationId) throws SQLException {
		String sql = "select notify_details from forward where target = ? and id != ? and enabled";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setString(1, TARGET);
			pstmt.setInt(2, notificationId);
			ResultSet rs = pstmt.executeQuery();
			Gson gson = new Gson();
			while(rs.next()) {
				NotifyDetails nd = gson.fromJson(rs.getString(1), NotifyDetails.class);
				if(nd != null && nd.interface_id == interfaceId && nd.if_map != null) {
					for(InterfaceFieldMap m : nd.if_map) {
						if(m.receives()) {
							return true;
						}
					}
				}
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
		return false;
	}

	// -------------------------------------------------------------------------
	// Sending a record
	// -------------------------------------------------------------------------

	/*
	 * Send a record.  Returns a summary for the notification log
	 */
	public String send(Connection sd, Connection cResults, int oId, int sId, String instanceId,
			String submitter, NotifyDetails nd) throws Exception {

		Interface i = new InterfaceManager().get(sd, oId, nd.interface_id);
		if(i == null) {
			throw new Exception("The interface of this notification no longer exists");
		}
		if(!i.enabled) {
			throw new Exception("Interface " + i.name + " is disabled");
		}

		if(Interface.TYPE_SHAREPOINT.equals(i.type)) {
			return sendSharePoint(sd, cResults, i, sId, instanceId, submitter, nd);
		} else if(Interface.TYPE_WFP.equals(i.type)) {
			return sendWfp(sd, cResults, i, sId, instanceId, nd);
		}
		throw new Exception("Records cannot be sent to interface " + i.name);
	}

	private String sendSharePoint(Connection sd, Connection cResults, Interface i, int sId,
			String instanceId, String submitter, NotifyDetails nd) throws Exception {

		SharePointConnection spConn = SharePointConnection.fromInterface(i);
		Map<String, Object> fields = new LinkedHashMap<>();
		for(InterfaceFieldMap m : nd.if_map) {
			if(m.sends()) {
				List<String> values = GeneralUtilityMethods.getResponseForQuestion(sd, cResults, sId, m.question, instanceId);
				fields.put(m.external, mapValue(m, values.size() > 0 ? values.get(0) : ""));
			}
		}

		if("update".equals(nd.if_operation) && !empty(nd.if_match_question)) {
			List<String> matchValues = GeneralUtilityMethods.getResponseForQuestion(
					sd, cResults, sId, nd.if_match_question, instanceId);
			String matchValue = matchValues.size() > 0 ? matchValues.get(0) : "";
			SharePointManager.updateListItem(spConn, nd.if_resource, nd.if_match_external, matchValue, fields);
		} else {
			SharePointManager.postListItem(spConn, nd.if_resource, fields, submitter);
		}
		return "SharePoint " + i.name + ": wrote to list '" + nd.if_resource + "'";
	}

	/*
	 * Build and push a WFP event
	 * The first event for a case is a create, the rest updates with only the changed fields
	 */
	private String sendWfp(Connection sd, Connection cResults, Interface i, int sId,
			String instanceId, NotifyDetails nd) throws Exception {

		String thread = getThread(sd, cResults, sId, instanceId);
		Link link = getLink(sd, i.id, thread);

		// The values to send, keyed by WFP field.  Contact fields hold one value per contact
		Map<String, List<String>> current = new LinkedHashMap<>();
		Map<String, InterfaceFieldMap> maps = new LinkedHashMap<>();
		for(InterfaceFieldMap m : nd.if_map) {
			if(m.sends()) {
				List<String> raw = GeneralUtilityMethods.getResponseForQuestion(sd, cResults, sId, m.question, instanceId);
				List<String> values = new ArrayList<>();
				for(String v : raw) {
					values.add(mapValue(m, v));
				}
				if(!m.external.startsWith("contact_data") && values.size() > 1) {
					values = values.subList(0, 1);		// A case field has one value
				}
				current.put(m.external, values);
				maps.put(m.external, m);
			}
		}

		List<String> caseNumber = current.get("case_data.case_number");
		if(caseNumber == null || caseNumber.isEmpty() || empty(caseNumber.get(0))) {
			throw new Exception("The case has no case number");
		}

		boolean create = (link == null);
		Map<String, List<String>> toSend = new LinkedHashMap<>();
		boolean contactChanged = false;
		for(Map.Entry<String, List<String>> e : current.entrySet()) {
			List<String> before = create ? null : link.lastSent.get(e.getKey());
			if(create || before == null || !before.equals(e.getValue())) {
				if(e.getKey().startsWith("contact_data")) {
					contactChanged = true;
				} else {
					toSend.put(e.getKey(), e.getValue());
				}
			}
		}
		if(!create && toSend.isEmpty() && !contactChanged) {
			return "WFP " + i.name + ": no changes to send for case " + caseNumber.get(0);
		}
		toSend.put("case_data.case_number", caseNumber);
		if(contactChanged) {
			// Contacts are sent whole, the guide does not say how to merge part of one
			for(Map.Entry<String, List<String>> e : current.entrySet()) {
				if(e.getKey().startsWith("contact_data")) {
					toSend.put(e.getKey(), e.getValue());
				}
			}
		}

		String now = timestamp();
		JsonObject caseData = new JsonObject();
		JsonArray contacts = new JsonArray();
		for(Map.Entry<String, List<String>> e : toSend.entrySet()) {
			InterfaceFieldMap m = maps.get(e.getKey());
			String type = m == null ? "number" : m.type;	// case_number is a number
			String[] path = e.getKey().split("\\.");
			if("case_data".equals(path[0])) {
				String v = e.getValue().isEmpty() ? null : e.getValue().get(0);
				setPath(caseData, path, 1, toJson(v, type));
			} else {
				for(int c = 0; c < e.getValue().size(); c++) {
					while(contacts.size() <= c) {
						contacts.add(new JsonObject());
					}
					setPath(contacts.get(c).getAsJsonObject(), path, 1, toJson(e.getValue().get(c), type));
				}
			}
		}
		if(!caseData.has("date_modified")) {
			caseData.addProperty("date_modified", now);
		}
		if(create && !caseData.has("date_created")) {
			caseData.addProperty("date_created", now);
		}

		String eventId = Ulid.next();
		String channel = WfpGatewayManager.channel(i, nd.if_target_agency);
		JsonObject event = new JsonObject();
		event.addProperty("case_id", eventId);
		event.addProperty("event_type", create ? "create" : "update");
		event.addProperty("source_agency", nvl(i.getConfig("agency")).toUpperCase());
		event.addProperty("target_agency", nd.if_target_agency.toUpperCase());
		event.addProperty("country", nvl(i.getConfig("country")).toUpperCase());
		event.addProperty("event_channel", channel);
		event.add("case_data", caseData);
		event.add("contact_data", contacts);

		new WfpGatewayManager().sendEvent(i, channel, event);

		saveLink(sd, i.id, thread, caseNumber.get(0), current, eventId);
		return "WFP " + i.name + ": " + (create ? "created" : "updated") + " case " + caseNumber.get(0)
				+ " on " + channel;
	}

	// -------------------------------------------------------------------------
	// Links between a Smap case and the record in the other system
	// -------------------------------------------------------------------------

	private static class Link {
		String externalId;
		Map<String, List<String>> lastSent;
	}

	private Link getLink(Connection sd, int interfaceId, String thread) throws SQLException {
		String sql = "select external_id, last_sent from interface_link where interface_id = ? and thread = ?";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, interfaceId);
			pstmt.setString(2, thread);
			ResultSet rs = pstmt.executeQuery();
			if(rs.next()) {
				Link l = new Link();
				l.externalId = rs.getString(1);
				String sent = rs.getString(2);
				l.lastSent = sent == null ? new LinkedHashMap<>()
						: new Gson().fromJson(sent, new TypeToken<LinkedHashMap<String, List<String>>>() {}.getType());
				if(l.lastSent == null) {
					l.lastSent = new LinkedHashMap<>();
				}
				return l;
			}
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
		return null;
	}

	private void saveLink(Connection sd, int interfaceId, String thread, String externalId,
			Map<String, List<String>> sent, String eventId) throws SQLException {
		String sql = "insert into interface_link (interface_id, thread, external_id, last_sent, last_event_id) "
				+ "values (?, ?, ?, ?::jsonb, ?) "
				+ "on conflict (interface_id, thread) do update set external_id = excluded.external_id, "
				+ "last_sent = excluded.last_sent, last_event_id = excluded.last_event_id, updated = now()";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, interfaceId);
			pstmt.setString(2, thread);
			pstmt.setString(3, externalId);
			pstmt.setString(4, new Gson().toJson(sent));
			pstmt.setString(5, eventId);
			pstmt.executeUpdate();
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	/*
	 * The case a record belongs to.  Updates to a case are separate records on the same thread
	 */
	private String getThread(Connection sd, Connection cResults, int sId, String instanceId) throws SQLException {
		String table = GeneralUtilityMethods.getMainResultsTable(sd, cResults, sId);
		if(table != null && GeneralUtilityMethods.hasColumn(cResults, table, "_thread")) {
			PreparedStatement pstmt = null;
			try {
				pstmt = cResults.prepareStatement("select _thread from " + table + " where instanceid = ?");
				pstmt.setString(1, instanceId);
				ResultSet rs = pstmt.executeQuery();
				if(rs.next() && rs.getString(1) != null) {
					return rs.getString(1);
				}
			} finally {
				if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
			}
		}
		return instanceId;
	}

	// -------------------------------------------------------------------------
	// SharePoint notifications in their earlier shape
	// The SharePoint Add-In, the workflow page and messages queued before the change use it
	// -------------------------------------------------------------------------

	/*
	 * The SharePoint interface used when none is named: the migrated one, otherwise the first
	 */
	public int defaultSharePoint(Connection sd, int oId) throws SQLException {
		String sql = "select id from interface where o_id = ? and type = ? "
				+ "order by (name = 'sharepointlist') desc, id limit 1";
		PreparedStatement pstmt = null;
		try {
			pstmt = sd.prepareStatement(sql);
			pstmt.setInt(1, oId);
			pstmt.setString(2, Interface.TYPE_SHAREPOINT);
			ResultSet rs = pstmt.executeQuery();
			return rs.next() ? rs.getInt(1) : 0;
		} finally {
			if(pstmt != null) {try{pstmt.close();} catch(SQLException e) {}}
		}
	}

	public static void setSharePoint(NotifyDetails nd, int interfaceId, String listTitle, String operation,
			String matchColumn, String matchField, List<SharePointColumnMap> columnMap) {
		nd.interface_id = interfaceId;
		nd.if_type = Interface.TYPE_SHAREPOINT;
		nd.if_resource = listTitle;
		nd.if_operation = empty(operation) ? "insert" : operation;
		nd.if_match_external = matchColumn;
		nd.if_match_question = matchField;
		nd.if_map = new ArrayList<>();
		if(columnMap != null) {
			for(SharePointColumnMap cm : columnMap) {
				InterfaceFieldMap m = new InterfaceFieldMap();
				m.question = cm.smap_field;
				m.external = cm.sp_column;
				m.direction = InterfaceFieldMap.OUT;
				nd.if_map.add(m);
			}
		}
	}

	public static ArrayList<SharePointColumnMap> getSharePointColumns(NotifyDetails nd) {
		ArrayList<SharePointColumnMap> columns = new ArrayList<>();
		if(nd != null && nd.if_map != null) {
			for(InterfaceFieldMap m : nd.if_map) {
				SharePointColumnMap cm = new SharePointColumnMap();
				cm.sp_column = m.external;
				cm.smap_field = m.question;
				columns.add(cm);
			}
		}
		return columns;
	}

	public static boolean isSharePoint(String target, NotifyDetails nd) {
		return TARGET.equals(target) && nd != null && Interface.TYPE_SHAREPOINT.equals(nd.if_type);
	}

	/*
	 * The workflow page shows a SharePoint notification as its own type of step
	 */
	public static String workflowTarget(String target, String notifyDetails) {
		if(TARGET.equals(target) && notifyDetails != null) {
			try {
				NotifyDetails nd = new Gson().fromJson(notifyDetails, NotifyDetails.class);
				if(isSharePoint(target, nd)) {
					return LEGACY_SHAREPOINT_TARGET;
				}
			} catch (Exception e) {
				log.info("Notification details not readable: " + e.getMessage());
			}
		}
		return target;
	}

	// -------------------------------------------------------------------------
	// Helpers
	// -------------------------------------------------------------------------

	private static String mapValue(InterfaceFieldMap m, String v) {
		if(v == null) {
			return "";
		}
		if(m.values != null && m.values.containsKey(v)) {
			return m.values.get(v);
		}
		return v;
	}

	private static JsonElement toJson(String v, String type) {
		if(v == null || v.isEmpty()) {
			return JsonNull.INSTANCE;
		}
		if("number".equals(type)) {
			try {
				return v.contains(".") ? new JsonPrimitive(Double.parseDouble(v)) : new JsonPrimitive(Long.parseLong(v));
			} catch (NumberFormatException e) {
				return new JsonPrimitive(v);
			}
		} else if("boolean".equals(type)) {
			String b = v.trim().toLowerCase();
			return new JsonPrimitive(b.equals("true") || b.equals("yes") || b.equals("1"));
		}
		return new JsonPrimitive(v);
	}

	/*
	 * Set a value at a dot path, creating objects along the way
	 */
	private static void setPath(JsonObject o, String[] path, int idx, JsonElement v) {
		if(idx == path.length - 1) {
			o.add(path[idx], v);
			return;
		}
		JsonElement child = o.get(path[idx]);
		if(child == null || !child.isJsonObject()) {
			child = new JsonObject();
			o.add(path[idx], child);
		}
		setPath(child.getAsJsonObject(), path, idx + 1, v);
	}

	private static String timestamp() {
		SimpleDateFormat f = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
		f.setTimeZone(TimeZone.getTimeZone("UTC"));
		return f.format(new Date());
	}

	private static boolean empty(String s) {
		return s == null || s.trim().isEmpty();
	}

	private static String nvl(String s) {
		return s == null ? "" : s.trim();
	}

}
