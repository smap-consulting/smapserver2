package org.smap.sdal.mcp.tools;

import java.sql.ResultSet;

import java.sql.PreparedStatement;

import java.util.ArrayList;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.CaseManager;
import org.smap.sdal.managers.RoleManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpData;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;
import org.smap.sdal.model.Survey;

/*
 * Give a case to somebody, or take it back.
 *
 * The same two access questions as a task, asked the same way.  The caller must be able to see the
 * record, because they are the one handing the work over; the assignee needs only to be in the
 * project.  Both are asked here because CaseManager.assignRecord does the update and no checking -
 * the checking lives in the endpoints that call it, so a tool calling it directly has to do the same
 * or it would be the one path into a case that asks nothing.
 *
 * Releasing and locking take no assignee: they are about whether anyone holds the case at all.
 */
public class CaseAssignTool extends AbstractMcpTool {

	private static final List<String> ACTIONS = Arrays.asList("assign", "release", "lock", "remove", "unassign_all");

	@Override
	public String getName() {
		return "case_assign";
	}

	@Override
	public String getTitle() {
		return "Assign a case";
	}

	@Override
	public String getDescription() {
		return "Gives a case to somebody, releases it so anyone can take it, or locks it. A case is a "
				+ "record, so find one with data_query. To give one away you must be able to see it. Closing is "
				+ "different - see case_settings. If the case's bundle allows multiple assignees (case_settings), "
				+ "assign adds the person to those who have it, a role adds everyone in it, and remove takes one "
				+ "person off; otherwise assign replaces whoever has it.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.WRITE;
	}

	@Override
	public boolean isMutating() {
		return true;
	}

	@Override
	public String getReversal() {
		return "case_assign again, to whoever held it before or with release";
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.ADMIN, Authorise.MANAGE, Authorise.MANAGE_TASKS);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"survey_id", property("integer", "The survey the case is in, from survey_list"),
				"instance_id", property("string", "The case's record, from data_query"),
				"action", property("string",
						"One of assign, release, lock, remove or unassign_all. Default assign. remove takes the "
						+ "assignee off the case; unassign_all and release take everybody off. A role, remove of "
						+ "somebody else, unassign_all, and release where a case has several assignees need an "
						+ "administrator or console administrator."),
				"assignee", property("string",
						"For assign: the username to give the case to.  For remove: the username to take off."),
				"role", property("string",
						"Optional, for assign: a role name, to give the case to everyone in it. Only when the "
						+ "case's bundle allows multiple assignees."),
				"note", property("string", "Optional. Why, recorded against the case."));
		schema.put("required", new String[] { "survey_id", "instance_id" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {

		int surveyId = intArg(arguments, "survey_id", 0);
		if(surveyId <= 0) {
			return new MCPToolResult("A survey_id is required. Use survey_list to find one.", true);
		}
		Survey survey = McpData.surveyById(ctx, surveyId);
		if(survey == null) {
			return new MCPToolResult("No such survey, or you do not have access to it.", true);
		}
		String instanceId = stringArg(arguments, "instance_id");
		if(instanceId == null || instanceId.trim().isEmpty()) {
			return new MCPToolResult("An instance_id is required: the case's record, from "
					+ "data_query.", true);
		}
		instanceId = instanceId.trim();

		String action = stringArg(arguments, "action");
		if(action == null || action.trim().isEmpty()) {
			action = "assign";
		}
		action = action.trim();
		if(!ACTIONS.contains(action)) {
			return new MCPToolResult("action has to be one of: " + String.join(", ", ACTIONS)
					+ ".", true);
		}

		/*
		 * The caller has to be able to see the record they are handing over.  This is the check the
		 * whole assignment model turns on, and it is asked of the caller rather than the assignee.
		 */
		if(!McpData.canSeeRecord(ctx, survey, instanceId)) {
			return new MCPToolResult("No such record, or you do not have access to it.", true);
		}

		String assignee = stringArg(arguments, "assignee");
		String roleName = stringArg(arguments, "role");
		String tableForCase = GeneralUtilityMethods.getMainResultsTableSurveyIdent(ctx.sd, ctx.cResults, survey.getIdent());
		CaseManager cm = new CaseManager(ctx.localisation);

		/*
		 * As in the console, managing who has a case is for administrators: giving it to a role, taking
		 * somebody else off, and taking everybody off.  Anyone can take themselves off.
		 */
		boolean multipleAssignees = tableForCase != null && cm.allowsMultipleAssignees(ctx.sd, tableForCase);
		boolean needsCaseAdmin = (action.equals("assign") && roleName != null && !roleName.trim().isEmpty())
				|| (action.equals("remove") && (assignee == null || !assignee.trim().equals(ctx.user)))
				|| action.equals("unassign_all")
				|| (action.equals("release") && multipleAssignees);
		if(needsCaseAdmin && !GeneralUtilityMethods.hasSecurityGroup(ctx.sd, ctx.user, Authorise.ADMIN_ID)
				&& !GeneralUtilityMethods.hasSecurityGroup(ctx.sd, ctx.user, Authorise.CONSOLE_ADMIN_ID)) {
			return new MCPToolResult("Only an administrator or console administrator can give a case to a role, "
					+ "take somebody else off a case, or take everybody off one. Nothing was changed.", true);
		}

		/*
		 * A role, or taking people off, are about the set of people who have a case
		 */
		if(tableForCase != null && ((action.equals("assign") && roleName != null && !roleName.trim().isEmpty())
				|| action.equals("remove") || action.equals("unassign_all"))) {
			boolean multiple = multipleAssignees;
			int changed;
			String text;
			if(action.equals("assign")) {
				if(!multiple) {
					return new MCPToolResult("This case's bundle does not allow multiple assignees, so it cannot be "
							+ "given to a role. Turn on multiple assignees with case_settings_set, or name one assignee.", true);
				}
				List<String> members = new ArrayList<>();
				int notAllowed = 0;
				RoleManager roleMgr = new RoleManager(ctx.localisation);
				try (PreparedStatement pstmt = ctx.sd.prepareStatement("select u.ident from users u "
						+ "join user_role ur on ur.u_id = u.id join role r on r.id = ur.r_id "
						+ "where r.name = ? and r.o_id = ? and u.o_id = r.o_id and u.temporary = false order by u.ident")) {
					pstmt.setString(1, roleName.trim());
					pstmt.setInt(2, GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user));
					ResultSet rs = pstmt.executeQuery();
					while(rs.next()) {
						String m = rs.getString(1);
						if(roleMgr.assignmentAllowed(ctx.sd, ctx.cResults, survey.getIdent(), instanceId, m, ctx.user, ctx.timezone, null)) {
							members.add(m);
						} else {
							notAllowed++;
						}
					}
				}
				if(members.isEmpty()) {
					return new MCPToolResult("Nobody in the role " + roleName.trim() + " can be given this case.", true);
				}
				changed = cm.addOwners(ctx.sd, ctx.cResults, ctx.localisation, tableForCase, instanceId, members,
						survey.getIdent(), CaseManager.SOURCE_MCP, roleName.trim(), ctx.user, stringArg(arguments, "note"));
				text = "Gave the case to the " + members.size() + " people in " + roleName.trim() + " who can have it"
						+ (notAllowed > 0 ? "; " + notAllowed + " could not." : ".");
			} else if(action.equals("remove")) {
				if(assignee == null || assignee.trim().isEmpty()) {
					return new MCPToolResult("remove needs an assignee: the username to take off the case.", true);
				}
				changed = cm.removeOwners(ctx.sd, ctx.cResults, ctx.localisation, tableForCase, instanceId,
						List.of(assignee.trim()), ctx.user, stringArg(arguments, "note"));
				text = "Took " + assignee.trim() + " off the case.";
			} else {
				changed = cm.removeOwners(ctx.sd, ctx.cResults, ctx.localisation, tableForCase, instanceId,
						null, ctx.user, stringArg(arguments, "note"));
				text = "Took everybody off the case.";
			}
			if(changed == 0) {
				return new MCPToolResult("No such case.", true);
			}
			Map<String, Object> data = new LinkedHashMap<>();
			data.put("action", action);
			data.put("survey", survey.getDisplayName());
			data.put("instanceid", instanceId);
			data.put("assignees", cm.getOwners(ctx.sd, ctx.cResults, tableForCase, instanceId));
			MCPToolResult result = new MCPToolResult(text);
			result.setStructuredContent(data);
			return result;
		}

		if(action.equals("assign")) {
			if(assignee == null || assignee.trim().isEmpty()) {
				return new MCPToolResult("assign needs an assignee: the username to give the case "
						+ "to. Use release to leave it for anyone to take.", true);
			}
			assignee = assignee.trim();
			if(GeneralUtilityMethods.getUserId(ctx.sd, assignee) <= 0) {
				return new MCPToolResult("There is no user called " + assignee + ".", true);
			}
			/* Project membership, the rule for who may be given work */
			RoleManager roleMgr = new RoleManager(ctx.localisation);
			if(!roleMgr.assignmentAllowed(ctx.sd, ctx.cResults, survey.getIdent(), instanceId,
					assignee, ctx.user, ctx.timezone, null)) {
				return new MCPToolResult(assignee + " is not a member of the project this case is "
						+ "in, so it cannot be given to them.", true);
			}
		} else {
			assignee = null;		// release and lock are about nobody in particular
		}

		String tableName = GeneralUtilityMethods.getMainResultsTableSurveyIdent(ctx.sd, ctx.cResults,
				survey.getIdent());
		if(tableName == null) {
			return new MCPToolResult("This survey has no data yet, so it has no cases.", true);
		}

		int count = new CaseManager(ctx.localisation).assignRecord(ctx.sd, ctx.cResults,
				ctx.localisation, tableName, instanceId, assignee, action, survey.getIdent(),
				stringArg(arguments, "note"), ctx.user, true, CaseManager.SOURCE_MCP);

		if(count == 0) {
			return new MCPToolResult("Nothing changed. The case may already be as you are asking "
					+ "for, or held by somebody else.", true);
		}

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("action", action);
		data.put("survey", survey.getDisplayName());
		data.put("instanceid", instanceId);
		data.put("assignee", assignee);
		data.put("assignees", new CaseManager(ctx.localisation).getOwners(ctx.sd, ctx.cResults, tableName, instanceId));

		String text;
		if(action.equals("assign")) {
			text = "Gave the case to " + assignee + ".";
		} else if(action.equals("release")) {
			text = "Released the case, so anyone in the project can take it.";
		} else {
			text = "Locked the case.";
		}

		MCPToolResult result = new MCPToolResult(text);
		result.setStructuredContent(data);
		return result;
	}
}
