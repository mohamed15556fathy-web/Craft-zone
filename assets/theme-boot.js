/* Craft Zone — theme boot: applies the saved theme before the first paint. */
(function(){try{var t=localStorage.getItem('cz-theme');if(t==='dark'||t==='light'){document.documentElement.setAttribute('data-theme',t);}}catch(e){}})();
