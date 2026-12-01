# Push this project to GitHub (Windows Command Prompt)

Create an **empty** GitHub repository named `aws-payments-lakehouse` first. Then open Command Prompt in this folder and run:

```bat
git init
git add .
git commit -m "Build replayable AWS payments event-time lakehouse"
git branch -M main
git remote add origin https://github.com/<YOUR_GITHUB_USERNAME>/aws-payments-lakehouse.git
git push -u origin main
```

Replace `<YOUR_GITHUB_USERNAME>`. If Git identity is not configured on this computer, run once:

```bat
git config --global user.name "Your Name"
git config --global user.email "your-github-email@example.com"
```

GitHub HTTPS authentication is handled through your configured Git Credential Manager/browser sign-in or a personal access token. Do not use your GitHub account password as an HTTPS Git password.
