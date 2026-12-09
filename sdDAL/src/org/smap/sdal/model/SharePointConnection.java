package org.smap.sdal.model;

/*
 * The settings needed to call SharePoint, read from a sharepoint interface
 * Holds secrets, so never serialise one to a client
 */
public class SharePointConnection {

	public String url;
	public String auth_type;		// "s2s" (default) or "ntlm"
	public String client_id;
	public String realm;
	public String cert_pem;
	public String domain;
	public String username;
	public String password;

	public static SharePointConnection fromInterface(Interface i) {
		SharePointConnection c = new SharePointConnection();
		c.url = i.getConfig("url");
		c.auth_type = i.getConfig("auth_type");
		if(c.auth_type == null || c.auth_type.isEmpty()) {
			c.auth_type = "s2s";
		}
		c.client_id = i.getConfig("client_id");
		c.realm = i.getConfig("realm");
		c.domain = i.getConfig("domain");
		c.username = i.getConfig("username");
		c.cert_pem = i.getSecret("cert_pem");
		c.password = i.getSecret("password");
		return c;
	}
}
