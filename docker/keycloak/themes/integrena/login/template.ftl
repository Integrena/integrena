<#macro registrationLayout bodyClass="" displayInfo=false displayMessage=true displayRequiredFields=false>
<!DOCTYPE html>
<html lang="${lang!'en'}">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="robots" content="noindex, nofollow" />
  <title>Sign in to Integrena</title>
  <#if properties.styles?has_content>
    <#list properties.styles?split(' ') as style>
      <link href="${url.resourcesPath}/${style}" rel="stylesheet" />
    </#list>
  </#if>
</head>
<body class="ig-auth-body">
  <main class="ig-auth-main">
    <div class="ig-auth-card">
      <div class="ig-auth-brand">
        <img
          src="${url.resourcesPath}/img/integrena-logo.webp"
          alt="Integrena"
          width="184"
          height="30"
          class="ig-auth-logo"
        />
      </div>

      <header class="ig-auth-header">
        <h1 class="ig-auth-title"><#nested "header"></h1>
      </header>

      <#if displayMessage && message?has_content && (message.type != 'warning' || !isAppInitiatedAction??)>
        <div role="alert" class="ig-auth-alert ig-auth-alert--${message.type}">
          ${kcSanitize(message.summary)?no_esc}
        </div>
      </#if>

      <div class="ig-auth-form-wrap">
        <#nested "form">
      </div>

      <#if displayInfo>
        <div class="ig-auth-info">
          <#nested "info">
        </div>
      </#if>
    </div>
  </main>
</body>
</html>
</#macro>
