// Copy only the public GET. No stored credentials or network requests.
const copyRead = document.getElementById('copyRead');
copyRead.addEventListener('click', async () => {
  const status = document.getElementById('readStatus');
  try {
    await navigator.clipboard.writeText(document.getElementById('qsSearchCode').textContent.trim());
    status.textContent = 'Copied';
  } catch {
    status.textContent = 'Select the command and copy it manually.';
  }
});
