# Pousser le projet sur GitHub

Le dossier `projet_immobilier_streaming/` contient déjà tous les fichiers. Suis ces étapes.

## 1. Créer le dépôt sur GitHub
Va sur https://github.com/new
- **Repository name** : `projet-immobilier-streaming`
- **Visibility** : Public
- **NE coche RIEN** (pas de README, pas de .gitignore, pas de licence) — le dossier local fournit déjà tout.
- Clique sur **Create repository**.

GitHub t'affiche alors l'URL du dépôt, du type :
`https://github.com/TON_PSEUDO/projet-immobilier-streaming.git`

## 2. Ouvrir un terminal dans le dossier du projet
```bash
cd "chemin/vers/projet_immobilier_streaming"
```
(Sur Mac : tu peux taper `cd ` puis glisser-déposer le dossier dans le terminal.)

## 3. Initialiser et pousser
Remplace `TON_PSEUDO` par ton nom d'utilisateur GitHub.

```bash
git init
git add .
git commit -m "Projet streaming immobilier : PySpark Structured Streaming + GraphFrames"
git branch -M main
git remote add origin https://github.com/TON_PSEUDO/projet-immobilier-streaming.git
git push -u origin main
```

Si Git te demande des identifiants, utilise ton pseudo + un **Personal Access Token**
(GitHub → Settings → Developer settings → Personal access tokens → Fine-grained,
permission "Contents: Read and write" sur ce dépôt). Le mot de passe classique
ne fonctionne plus pour le push.

## 4. Vérifier
Recharge la page du dépôt sur GitHub : les 8 fichiers doivent apparaître.

---

### (Optionnel) Faire une archive .zip
Depuis le dossier parent :
```bash
zip -r projet-immobilier-streaming.zip projet_immobilier_streaming -x "*__pycache__*" "*.pyc"
```
