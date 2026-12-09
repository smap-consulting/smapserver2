package org.smap.sdal.model;

import java.sql.Timestamp;
import java.util.ArrayList;

public class NotifyDetails {

	// Interface target, records sent to SharePoint or the WFP Gateway
	public int interface_id;
	public String if_type;					// Type of the interface, kept here so lists need not look it up
	public String if_resource;				// SharePoint list title
	public String if_operation;				// SharePoint: insert or update
	public String if_match_external;		// SharePoint column that identifies the row (update)
	public String if_match_question;		// Question whose value is matched (update)
	public String if_target_agency;			// WFP: agency the events are sent to
	public ArrayList<InterfaceFieldMap> if_map;
	public ArrayList<String> emails;
	public int emailQuestion = 0;				// legacy question identifier
	public String emailQuestionName = null;
	public  String emailMeta;
	public String smtp_host = null;
	public String email_domain = null;
	public String from = null;
	public String subject = null;
	public String content = null;
	public String attach = null;
	public boolean include_references;
	public boolean emailAssigned;
	public boolean launched_only;
	public String callback_url;
	public int pdfTemplateId;
	public String survey_case;
	public String survey_case_name;     // display name of the case survey
	public String assign_question;
	public String ourNumber;			// For SMS / WhatsApp notifications
	public String msgChannel;
	public Timestamp ts;				// Timestamp of message
	public String report_type;			// Pre-configured report for periodic notifications, e.g. "ops_summary" (empty = survey report)
}
