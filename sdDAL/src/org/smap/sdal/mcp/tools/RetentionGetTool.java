package org.smap.sdal.mcp.tools;

import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.managers.RetentionManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpData;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;
import org.smap.sdal.model.RetentionStatus;

import com.google.gson.Gson;

/*
 * A bundle's retention: how long its cases are kept, what happens then, and how many are due
 */
public class RetentionGetTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "retention_get";
	}

	@Override
	public String getTitle() {
		return "Get retention";
	}

	@Override
	public String getDescription() {
		return "How long a survey bundle keeps its cases after they close (only a bundle with a case status question and "
				+ "closed statuses can set one), whether they are then deleted or anonymised, how many are due now and within 30 days, "
				+ "and the last disposal. Give months and action to see what a change would do before making it.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.READ;
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.ADMIN, Authorise.ANALYST);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"survey_id", property("integer", "A survey of the bundle"),
				"months", property("integer", "Optional. A retention period to preview, 0 for none"),
				"action", property("string", "Optional. delete or anonymise, to preview"));
		schema.put("required", new String[] { "survey_id" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int surveyId = intArg(arguments, "survey_id", 0);
		if(surveyId <= 0 || McpData.surveyById(ctx, surveyId) == null) {
			return new MCPToolResult("No such survey, or you do not have access to it. Use survey_list.", true);
		}
		Integer months = arguments.get("months") == null ? null : intArg(arguments, "months", 0);
		if(months != null && (months < 0 || months > 1200)) {
			return new MCPToolResult("months must be between 0 and 1200.", true);
		}
		RetentionStatus s = new RetentionManager(ctx.localisation).getStatus(ctx.sd, ctx.cResults, surveyId,
				months, stringArg(arguments, "action"), ctx.timezone);
		MCPToolResult result = new MCPToolResult(RetentionSetTool.describe(s));
		@SuppressWarnings("unchecked")
		Map<String, Object> data = new Gson().fromJson(new Gson().toJson(s), Map.class);
		result.setStructuredContent(data);
		return result;
	}
}
