package org.smap.sdal.mcp.tools;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.CaseLinkManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpData;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;

/*
 * Link one case to another
 */
public class CaseLinkAddTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "case_link_add";
	}

	@Override
	public String getTitle() {
		return "Link two cases";
	}

	@Override
	public String getDescription() {
		return "Links a case to another, in the same survey or another one. type is related, duplicate (the first "
				+ "case is a duplicate of the second) or parent (the first case is the parent of the second). Both "
				+ "cases show the link and it is added to the timeline of both.";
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
		return "case_link_remove";
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.ANALYST, Authorise.ADMIN, Authorise.MANAGE);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"survey_id", property("integer", "The first case's survey"),
				"instance_id", property("string", "Any version of the first case's record"),
				"to_survey_id", property("integer", "The second case's survey"),
				"to_instance_id", property("string", "Any version of the second case's record"),
				"type", property("string", "related, duplicate or parent"),
				"note", property("string", "Optional. Why they are linked"));
		schema.put("required", new String[] { "survey_id", "instance_id", "to_survey_id", "to_instance_id", "type" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int surveyId = intArg(arguments, "survey_id", 0);
		int toSurveyId = intArg(arguments, "to_survey_id", 0);
		if(surveyId <= 0 || McpData.surveyById(ctx, surveyId) == null
				|| toSurveyId <= 0 || McpData.surveyById(ctx, toSurveyId) == null) {
			return new MCPToolResult("No such survey, or you do not have access to it. Use survey_list.", true);
		}
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		int id;
		try {
			id = new CaseLinkManager(ctx.localisation).add(ctx.sd, ctx.cResults, oId, surveyId,
					stringArg(arguments, "instance_id"), toSurveyId, stringArg(arguments, "to_instance_id"),
					stringArg(arguments, "type"), stringArg(arguments, "note"), ctx.user, ctx.timezone);
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage(), true);
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("id", id);
		MCPToolResult result = new MCPToolResult("Link " + id + " added. Remove it with case_link_remove.");
		result.setStructuredContent(data);
		return result;
	}
}
