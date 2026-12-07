const fs = require('fs');const path = require('path');
async function verificarEstadoOficial(job, tenant, { axios, clientes = JSON.parse(fs.readFileSync(path.join(__dirname,'automation-state-guard-clients.json'),'utf8')) } = {}) {
 const meta = JSON.parse(job.automation_meta_json || '{}');
 if (!meta.runtime_key && !clientes.includes(job.client_id)) return true;
 if (!tenant?.wp_url || !tenant.api_key) throw Error('automation_state_configuration_missing');
 const {data} = await axios.get(String(tenant.wp_url).replace(/\/$/,'')+'/wp-json/alethe-crm/v1/automations',{headers:{Authorization:'Bearer '+tenant.api_key},timeout:12000});
 if (!Array.isArray(data?.automations)) throw Error('automation_state_response_invalid');
 const matches = data.automations.filter(a => a.flow === (meta.flow || job.flow_name) && a.trigger_event === job.event_name && (meta.runtime_key ? a.runtime_key === meta.runtime_key : Number(a.id) === Number(meta.id || job.automation_id) && a.template_name === job.template_name));
 return matches.length === 1 && Number(matches[0].is_active) === 1 && matches[0].whatsapp_provider === 'official';
}
module.exports={verificarEstadoOficial};
