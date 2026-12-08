// Second PBX (webphone box). Everything webphone-related is off unless DB2_URL is set.
import "../config.js"; // loads .env first
import mysql from "mysql2/promise";

export const WP = "webphone";
export const wpPool = process.env.DB2_URL ? mysql.createPool(process.env.DB2_URL) : null;
// on .250, rows from this trunk are the second copy of a webphone call
export const SKIP_WEBRTC = wpPool ? "AND channel NOT LIKE 'SIP/PJSIP-WEBRTC-SERVER-%'" : "";